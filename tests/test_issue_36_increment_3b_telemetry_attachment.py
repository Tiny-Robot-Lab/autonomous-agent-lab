"""Focused deterministic tests for Issue #36 Increment 3B: bounded operational
telemetry reading and attachment.

Covers the narrow reader seam, normalization, pure attachment authority,
envelope/nested reconciliation, turn-ID behavior, attempts/transitions,
unattached markers, completeness, wrapper read timing, recovery and
reassignment, privacy, and regression scope. Adds no route, authorization
wiring, writer, store, index, lock, transaction, generation counter,
snapshot, or Increment 4 behavior. Externally inert.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
from agent_contracts import (
    TRACE_MAX_NESTING_DEPTH,
    TRACE_RESPONSE_ALLOWLIST,
    ActiveClaim,
    FallbackTransition,
    InferenceExecutionTelemetry,
    TraceRootProjection,
    TraceTaskProjection,
    TraceTurnProjection,
    check_no_credential_bearing_keys,
    compute_root_telemetry_status,
    reject_forbidden_trace_fields,
)
from orchestrator.application.ports import (
    TraceTelemetryObservation,
    TraceTelemetryRead,
    TraceTelemetryReader,
)
from orchestrator.application.trace_assembly import (
    AssembleAuthoritativeTrace,
    TraceNotRootError,
)
from orchestrator.application.trace_telemetry import (
    TRACE_TELEMETRY_READ_LIMIT,
    attach_telemetry_to_trace,
)
from orchestrator.application.trace_with_telemetry import AssembleTraceWithTelemetry
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

pytestmark = pytest.mark.anyio

TS = "2026-11-30T10:00:00Z"
TS_LATER = "2026-11-30T10:05:00Z"


# ---------------------------------------------------------------------------
# Builders
# ---------------------------------------------------------------------------


def _telem(
    index: int,
    provider: str,
    status: str = "succeeded",
    latency: float = 5.0,
    failure: str | None = None,
    turn_id: str | None = None,
    assignment_id: str | None = None,
    execution_kind: str | None = None,
    continuation_version: int | None = None,
    **extra: Any,
) -> InferenceExecutionTelemetry:
    kwargs: dict[str, Any] = {
        "provider_name": provider,
        "attempt_index": index,
        "latency_ms": latency,
        "status": status,
    }
    if status != "succeeded":
        kwargs["failure_reason"] = failure or "timeout"
    if turn_id is not None:
        kwargs["turn_id"] = turn_id
    if assignment_id is not None:
        kwargs["assignment_id"] = assignment_id
    if execution_kind is not None:
        kwargs["execution_kind"] = execution_kind
    if continuation_version is not None:
        kwargs["continuation_version"] = continuation_version
    kwargs.update(extra)
    return InferenceExecutionTelemetry(**kwargs)


def _trans(
    index: int,
    failed: str = "cloudflare",
    target: str = "gemini",
    reason: str = "invalid_response",
    turn_id: str | None = None,
    assignment_id: str | None = None,
    execution_kind: str | None = None,
    continuation_version: int | None = None,
) -> FallbackTransition:
    kwargs: dict[str, Any] = {
        "failed_provider": failed,
        "target_provider": target,
        "reason": reason,
        "attempt_index": index,
    }
    if turn_id is not None:
        kwargs["turn_id"] = turn_id
    if assignment_id is not None:
        kwargs["assignment_id"] = assignment_id
    if execution_kind is not None:
        kwargs["execution_kind"] = execution_kind
    if continuation_version is not None:
        kwargs["continuation_version"] = continuation_version
    return FallbackTransition(**kwargs)


def _obs(
    task_id: str | None,
    *,
    event_id: str = "1000-0",
    position: tuple[int, int] = (1000, 0),
    order: int = 0,
    envelope_assignment: str | None = None,
    envelope_turn: str | None = None,
    envelope_kind: str | None = None,
    envelope_version: int | None = None,
    attempt: InferenceExecutionTelemetry | None = None,
    transition: FallbackTransition | None = None,
    malformed: bool = False,
) -> TraceTelemetryObservation:
    return TraceTelemetryObservation(
        event_id=event_id,
        stream_position=position,
        stream_order=order,
        task_id=task_id,
        envelope_assignment_id=envelope_assignment,
        envelope_turn_id=envelope_turn,
        envelope_execution_kind=envelope_kind,
        envelope_continuation_version=envelope_version,
        attempt=attempt,
        transition=transition,
        is_malformed=malformed,
    )


def _turn(task_id: str, assignment_id: str, **overrides: Any) -> TraceTurnProjection:
    base: dict[str, Any] = {
        "task_id": task_id,
        "assignment_id": assignment_id,
        "turn_identity_status": "not_retained",
    }
    base.update(overrides)
    return TraceTurnProjection(**base)


def _task(
    task_id: str,
    root_id: str,
    turns: tuple[TraceTurnProjection, ...] = (),
    parent_id: str | None = None,
    children: tuple[str, ...] = (),
) -> TraceTaskProjection:
    return TraceTaskProjection(
        task_id=task_id,
        root_task_id=root_id,
        parent_task_id=parent_id,
        child_task_ids=children,
        turns=turns,
    )


def _root(
    root_id: str,
    tasks: tuple[TraceTaskProjection, ...],
    structural: str = "in_progress",
    telemetry: str = "not_recorded",
) -> TraceRootProjection:
    return TraceRootProjection(
        root_task_id=root_id,
        structural_status=structural,
        telemetry_status=telemetry,
        tasks=tasks,
    )


def _single_turn_root(
    task_id: str = "root-1",
    assignment_id: str = "assign-1",
    **turn_overrides: Any,
) -> TraceRootProjection:
    turn = _turn(task_id, assignment_id, **turn_overrides)
    return _root(task_id, (_task(task_id, task_id, (turn,)),))


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class InMemoryTraceTelemetryReader:
    """In-memory fake satisfying the narrow reader protocol structurally."""

    def __init__(
        self,
        observations: tuple[TraceTelemetryObservation, ...] = (),
        window_truncated: bool = False,
    ) -> None:
        self._observations = tuple(observations)
        if type(window_truncated) is not bool:
            raise TypeError("window_truncated must be a bool")
        self._window_truncated = window_truncated
        self.reads: list[tuple[str, ...]] = []

    async def read_trace_telemetry(self, task_ids: Any) -> TraceTelemetryRead:
        self.reads.append(tuple(task_ids))
        scope = set(task_ids)
        kept = tuple(obs for obs in self._observations if obs.task_id in scope)
        return TraceTelemetryRead(
            observations=kept, window_truncated=self._window_truncated
        )


class RecordingFakeRedisClient:
    """Fake Redis client proving the reader issues only bounded XREVRANGE."""

    def __init__(self, rows: list[tuple[Any, Any]]) -> None:
        self._rows = list(rows)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def xrevrange(self, name: str, count: int | None = None) -> list[Any]:
        self.calls.append((name, {"count": count}))
        return list(self._rows)


def _gateway(rows: list[tuple[Any, Any]]) -> Any:
    from orchestrator.infrastructure.redis_adapter import RedisGateway

    gateway = RedisGateway.__new__(RedisGateway)
    gateway._client = RecordingFakeRedisClient(rows)  # type: ignore[attr-defined]
    return gateway


def _row(event_id: Any, **fields: Any) -> tuple[Any, dict[Any, Any]]:
    raw: dict[Any, Any] = {}
    for key, value in fields.items():
        encoded_key = key.encode("utf-8") if isinstance(key, str) else key
        if isinstance(value, dict):
            raw[encoded_key] = json.dumps(value).encode("utf-8")
        elif value is None:
            raw[encoded_key] = b""
        elif isinstance(value, bytes):
            raw[encoded_key] = value
        else:
            raw[encoded_key] = str(value).encode("utf-8")
    encoded_id = event_id.encode("utf-8") if isinstance(event_id, str) else event_id
    return (encoded_id, raw)


def _attempt_payload(
    index: int = 0,
    provider: str = "gemini",
    status: str = "succeeded",
    failure: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "provider_name": provider,
        "attempt_index": index,
        "latency_ms": 5.0,
        "status": status,
    }
    if status != "succeeded":
        payload["failure_reason"] = failure or "timeout"
    payload.update(extra)
    return payload


def _transition_payload(
    index: int = 0,
    failed: str = "cloudflare",
    target: str = "gemini",
    reason: str = "invalid_response",
) -> dict[str, Any]:
    return {
        "failed_provider": failed,
        "target_provider": target,
        "reason": reason,
        "attempt_index": index,
    }


# ---------------------------------------------------------------------------
# Reader and normalization (requirements 1-21)
# ---------------------------------------------------------------------------


async def test_reader_uses_bounded_xrevrange_on_existing_stream() -> None:
    gateway = _gateway([_row("1000-0", task_id="t-1")])
    result = await gateway.read_trace_telemetry(["t-1"])
    assert isinstance(result, TraceTelemetryRead)
    assert result.observations == ()
    assert result.window_truncated is False
    assert gateway._client.calls == [("agent.events", {"count": 501})]
    assert TRACE_TELEMETRY_READ_LIMIT == 500


async def test_reader_returns_oldest_first_deterministic_order() -> None:
    rows = [
        _row("3000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(2)),
        _row("2000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(1)),
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(0)),
    ]
    gateway = _gateway(rows)
    result = await gateway.read_trace_telemetry(["t-1"])
    assert isinstance(result, TraceTelemetryRead)
    assert result.window_truncated is False
    assert [obs.event_id for obs in result.observations] == [
        "1000-0", "2000-0", "3000-0"]
    assert [obs.stream_order for obs in result.observations] == [0, 1, 2]
    assert result.observations[0].stream_position == (1000, 0)


async def test_reader_filters_to_supplied_task_scope() -> None:
    rows = [
        _row("2000-0", task_id="other", assignment_id="a-9",
             inference_telemetry=_attempt_payload(0)),
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(0)),
    ]
    gateway = _gateway(rows)
    result = await gateway.read_trace_telemetry(["t-1"])
    assert [obs.task_id for obs in result.observations] == ["t-1"]
    assert isinstance(result, TraceTelemetryRead)
    assert isinstance(result.observations, tuple)


async def test_reader_ignores_unrelated_task_entries() -> None:
    rows = [
        _row("1000-0", task_id="unrelated", assignment_id="a-9",
             inference_telemetry=_attempt_payload(0))
    ]
    gateway = _gateway(rows)
    result = await gateway.read_trace_telemetry(["t-1"])
    assert result.observations == ()
    assert result.window_truncated is False


async def test_reader_excludes_detail_field() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             detail="Completed: secret prompt text",
             inference_telemetry=_attempt_payload(0))
    ]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert "detail" not in type(obs).__dataclass_fields__
    assert not hasattr(obs, "detail")


async def test_reader_excludes_routing_dictionary() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             routing_decision={"rationale": "secret", "candidates": []},
             inference_telemetry=_attempt_payload(0))
    ]
    gateway = _gateway(rows)
    read = await gateway.read_trace_telemetry(["t-1"])
    assert read.window_truncated is False
    (obs,) = read.observations
    assert "routing_decision" not in type(obs).__dataclass_fields__
    assert not hasattr(obs, "routing_decision")
    assert not hasattr(obs, "routing")


async def test_reader_excludes_tool_telemetry() -> None:
    tool_only = _row(
        "1000-0", task_id="t-1",
        tool_execution_telemetry={
            "tool_name": "search", "agent_id": "a", "call_id": "c",
            "duration_ms": 1.0, "outcome": "succeeded",
            "argument_size_bytes": 1, "result_size_bytes": 2,
        },
    )
    gateway = _gateway([tool_only])
    tool_read = await gateway.read_trace_telemetry(["t-1"])
    assert tool_read.observations == ()
    assert tool_read.window_truncated is False
    mixed = _row(
        "1001-0", task_id="t-1", assignment_id="a-1",
        tool_execution_telemetry={
            "tool_name": "search", "agent_id": "a", "call_id": "c",
            "duration_ms": 1.0, "outcome": "succeeded",
            "argument_size_bytes": 1, "result_size_bytes": 2,
        },
        inference_telemetry=_attempt_payload(0),
    )
    gateway = _gateway([mixed])
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert "tool_execution_telemetry" not in type(obs).__dataclass_fields__
    assert obs.attempt is not None and obs.attempt.attempt_index == 0


async def test_reader_never_returns_raw_event_dictionaries() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(0),
             fallback_transition=_transition_payload(0))
    ]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert isinstance(obs, TraceTelemetryObservation)
    assert isinstance(obs.attempt, InferenceExecutionTelemetry)
    assert isinstance(obs.transition, FallbackTransition)
    for value in (
        obs.event_id, obs.stream_position, obs.stream_order, obs.task_id,
        obs.envelope_assignment_id, obs.envelope_turn_id,
        obs.envelope_execution_kind, obs.envelope_continuation_version,
        obs.attempt, obs.transition, obs.is_malformed,
    ):
        assert not isinstance(value, dict)


async def test_reader_parses_safe_typed_attempt() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1", turn_id="turn-9",
             execution_kind="initial", continuation_version="2",
             inference_telemetry=_attempt_payload(0, provider="gemini"))
    ]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is False
    assert obs.envelope_assignment_id == "a-1"
    assert obs.envelope_turn_id == "turn-9"
    assert obs.envelope_execution_kind == "initial"
    assert obs.envelope_continuation_version == 2
    assert obs.attempt is not None
    assert obs.attempt.provider_name == "gemini"
    assert obs.transition is None


async def test_reader_parses_safe_typed_transition() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             fallback_transition=_transition_payload(0))
    ]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is False
    assert obs.attempt is None
    assert obs.transition is not None
    assert obs.transition.failed_provider == "cloudflare"
    assert obs.transition.reason == "invalid_response"


async def test_reader_handles_attempt_and_transition_in_one_event() -> None:
    rows = [
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(
                 0, provider="cloudflare", status="fallback_eligible_failure"),
             fallback_transition=_transition_payload(0))
    ]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is False
    assert obs.attempt is not None and obs.attempt.provider_name == "cloudflare"
    assert obs.transition is not None and obs.transition.target_provider == "gemini"


async def test_reader_flags_malformed_json() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 inference_telemetry="{not-json")]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.attempt is None
    assert obs.task_id == "t-1"
    assert obs.envelope_assignment_id == "a-1"


async def test_reader_flags_wrong_type_event_payload() -> None:
    raw = {b"task_id": b"t-1", b"assignment_id": b"a-1",
           b"inference_telemetry": b"[1, 2]"}
    gateway = _gateway([(b"1000-0", raw)])
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.attempt is None


async def test_reader_ignores_absent_task_id() -> None:
    gateway = _gateway([_row("1000-0", inference_telemetry=_attempt_payload(0))])
    absent = await gateway.read_trace_telemetry(["t-1"])
    assert absent.observations == ()
    assert absent.window_truncated is False
    gateway = _gateway([_row("1000-0", task_id="   ",
                             inference_telemetry=_attempt_payload(0))])
    blank = await gateway.read_trace_telemetry(["t-1"])
    assert blank.observations == ()
    assert blank.window_truncated is False


async def test_reader_flags_invalid_attempt_fields() -> None:
    bad_payloads = [
        _attempt_payload(0, status="bogus"),
        {**_attempt_payload(0), "attempt_index": -1},
        {**_attempt_payload(0), "latency_ms": -5.0},
        {**_attempt_payload(0), "provider_name": "   "},
        _attempt_payload(0, status="fallback_eligible_failure",
                         failure="HAS SPACES"),
    ]
    for index, payload in enumerate(bad_payloads):
        rows = [_row(f"{1000 + index}-0", task_id="t-1", assignment_id="a-1",
                     inference_telemetry=payload)]
        gateway = _gateway(rows)
        (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
        assert obs.is_malformed is True, payload
        assert obs.attempt is None


async def test_reader_keeps_legacy_free_text_transition_for_attachment() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 fallback_transition=_transition_payload(0, reason="went Boom!"))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    # The operational contract accepts free text; the trace-safe
    # mapping (tested below) rejects it rather than sanitizing it.
    assert obs.is_malformed is False
    assert obs.transition is not None
    projection = _single_turn_root("t-1", "a-1")
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    assert enriched.telemetry_status == "partial"


async def test_reader_applies_strict_byte_decoding() -> None:
    raw = {b"task_id": b"t-1", b"assignment_id": b"a-1",
           b"inference_telemetry": b"\xff\xfe invalid"}
    gateway = _gateway([(b"1000-0", raw)])
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.attempt is None
    bad_id = {b"task_id": b"\xff\xfe",
              b"inference_telemetry": json.dumps(_attempt_payload(0)).encode()}
    gateway = _gateway([(b"1001-0", bad_id)])
    dropped = await gateway.read_trace_telemetry(["t-1"])
    assert dropped.observations == ()
    assert dropped.window_truncated is False


async def test_reader_flags_malformed_stream_id() -> None:
    rows = [_row("not-a-stream-id", task_id="t-1", assignment_id="a-1",
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.stream_position == (0, 0)
    assert obs.attempt is not None
    assert obs.task_id == "t-1"


async def test_reader_retains_duplicate_payloads_for_deduplication() -> None:
    payload = _attempt_payload(0)
    rows = [
        _row("2000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=payload),
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=payload),
    ]
    gateway = _gateway(rows)
    result = await gateway.read_trace_telemetry(["t-1"])
    assert result.window_truncated is False
    assert len(result.observations) == 2
    assert result.observations[0].event_id == "1000-0"
    assert result.observations[1].event_id == "2000-0"


async def test_reader_is_structurally_read_only() -> None:
    fake = InMemoryTraceTelemetryReader()
    assert isinstance(fake, TraceTelemetryReader)
    gateway = _gateway([])
    assert isinstance(gateway, TraceTelemetryReader)
    protocol_members = {
        name for name in dir(TraceTelemetryReader) if not name.startswith("_")
    }
    assert protocol_members == {"read_trace_telemetry"}
    for name in ("publish", "record", "write", "save", "delete", "xadd"):
        assert not hasattr(fake, name)
    assert not hasattr(TraceTelemetryReader, "publish")


async def test_reader_requires_no_acl_or_replay_change() -> None:
    template = (Path(__file__).resolve().parent.parent
                / "infrastructure" / "redis" / "users.acl.template")
    text = template.read_text(encoding="utf-8")
    orchestrator = next(
        line for line in text.splitlines() if line.startswith("user orchestrator ")
    )
    assert "+xrevrange" in orchestrator
    assert "~agent.events" in orchestrator
    for forbidden in ("+xread", "+xrange", "+xgroup", "+blpop"):
        assert forbidden not in orchestrator
    gateway = _gateway([_row("1000-0", task_id="t-1",
                             inference_telemetry=_attempt_payload(0))])
    await gateway.read_trace_telemetry(["t-1"])
    assert gateway._client.calls == [("agent.events", {"count": 501})]
    import orchestrator.infrastructure.redis_adapter as adapter_module

    tree = ast.parse(Path(adapter_module.__file__).read_text(encoding="utf-8"))
    target = next(
        node for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "read_trace_telemetry"
    )
    client_calls = {
        node.attr
        for node in ast.walk(target)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Attribute)
        and node.value.attr == "_client"
    }
    assert client_calls == {"xrevrange"}


# ---------------------------------------------------------------------------
# Bounded observation window and truncation (completeness correction)
#
# The approximate stream writer may retain more than
# TRACE_TELEMETRY_READ_LIMIT entries, so one observation window can
# never prove completeness when truncation is detected.
# ---------------------------------------------------------------------------


def _newest_first_rows(count: int) -> list[tuple[Any, Any]]:
    """Build ``count`` stream rows in XREVRANGE (newest-first) order."""
    return [
        _row(f"{9000 - index}-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(0))
        for index in range(count)
    ]


async def test_reader_requests_limit_plus_one_lookahead() -> None:
    gateway = _gateway([_row("1000-0", task_id="t-1",
                             inference_telemetry=_attempt_payload(0))])
    read = await gateway.read_trace_telemetry(["t-1"])
    assert isinstance(read, TraceTelemetryRead)
    assert read.window_truncated is False
    assert gateway._client.calls == [
        ("agent.events", {"count": TRACE_TELEMETRY_READ_LIMIT + 1})]
    assert TRACE_TELEMETRY_READ_LIMIT == 500


async def test_reader_zero_entries_reports_no_truncation() -> None:
    read = await _gateway([]).read_trace_telemetry(["t-1"])
    assert read == TraceTelemetryRead(observations=(), window_truncated=False)


async def test_reader_fewer_than_limit_retains_all_without_truncation() -> None:
    rows = [
        _row("1002-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(0)),
        _row("1001-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(1)),
        _row("1000-0", task_id="t-1", assignment_id="a-1",
             inference_telemetry=_attempt_payload(2)),
    ]
    read = await _gateway(rows).read_trace_telemetry(["t-1"])
    assert read.window_truncated is False
    assert [obs.event_id for obs in read.observations] == [
        "1000-0", "1001-0", "1002-0"]
    assert [obs.stream_order for obs in read.observations] == [0, 1, 2]


async def test_reader_exactly_limit_entries_reports_no_truncation() -> None:
    read = await _gateway(_newest_first_rows(500)).read_trace_telemetry(
        ["t-1"])
    assert read.window_truncated is False
    assert len(read.observations) == 500
    assert read.observations[0].event_id == "8501-0"
    assert read.observations[-1].event_id == "9000-0"
    assert [obs.stream_order for obs in read.observations] == list(range(500))


async def test_reader_limit_plus_one_truncates_oldest_and_retains_window() -> None:
    gateway = _gateway(_newest_first_rows(501))
    read = await gateway.read_trace_telemetry(["t-1"])
    assert gateway._client.calls == [("agent.events", {"count": 501})]
    assert read.window_truncated is True
    assert len(read.observations) == 500
    kept_ids = [obs.event_id for obs in read.observations]
    assert "8500-0" not in kept_ids
    assert kept_ids[0] == "8501-0"
    assert kept_ids[-1] == "9000-0"
    assert [obs.stream_order for obs in read.observations] == list(range(500))


async def test_reader_truncation_bounded_by_single_lookahead_call() -> None:
    gateway = _gateway(_newest_first_rows(600))
    read = await gateway.read_trace_telemetry(["t-1"])
    assert gateway._client.calls == [("agent.events", {"count": 501})]
    assert read.window_truncated is True
    assert len(read.observations) == 500


async def test_reader_dropped_prefix_does_not_leak_into_observations() -> None:
    newest = _newest_first_rows(500)
    oldest_conflict = _row(
        "100-0", task_id="t-1", assignment_id="a-1",
        inference_telemetry=_attempt_payload(
            0, provider="openai", status="fallback_eligible_failure"))
    read = await _gateway(newest + [oldest_conflict]).read_trace_telemetry(
        ["t-1"])
    assert read.window_truncated is True
    assert len(read.observations) == 500
    assert "100-0" not in [obs.event_id for obs in read.observations]
    assert {obs.attempt.provider_name for obs in read.observations} == {
        "gemini"}


async def test_truncated_perfect_visible_history_reports_partial() -> None:
    newest = _newest_first_rows(500)
    oldest_conflict = _row(
        "100-0", task_id="t-1", assignment_id="a-1",
        inference_telemetry=_attempt_payload(
            0, provider="openai", status="fallback_eligible_failure"))
    read = await _gateway(newest + [oldest_conflict]).read_trace_telemetry(
        ["t-1"])
    assert read.window_truncated is True
    enriched = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"), read)
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "complete"
    assert enriched.telemetry_status == "partial"
    assert enriched.structural_status == "in_progress"
    control = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"), read.observations)
    assert control.telemetry_status == "complete"


async def test_truncation_without_matching_visible_events_reports_partial() -> None:
    rows = [
        _row(f"{9000 - index}-0", task_id="other", assignment_id="a-9",
             inference_telemetry=_attempt_payload(0))
        for index in range(501)
    ]
    read = await _gateway(rows).read_trace_telemetry(["t-1"])
    assert read.window_truncated is True
    assert read.observations == ()
    enriched = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"), read)
    assert enriched.telemetry_status == "partial"
    assert enriched.tasks[0].turns[0].telemetry is None
    assert enriched.structural_status == "in_progress"


async def test_truncation_with_otherwise_aged_out_evidence_reports_partial() -> None:
    projection = _single_turn_root(
        "t-1", "a-1", terminal_status="completed")
    control = attach_telemetry_to_trace(
        projection,
        TraceTelemetryRead(observations=(), window_truncated=False))
    assert control.telemetry_status == "aged_out"
    enriched = attach_telemetry_to_trace(
        projection,
        TraceTelemetryRead(observations=(), window_truncated=True))
    assert enriched.telemetry_status == "partial"
    assert enriched.structural_status == control.structural_status


async def test_truncation_with_otherwise_not_recorded_reports_partial() -> None:
    projection = _single_turn_root(
        "t-1", "a-1", claim_id="claim-1", fencing_epoch=1)
    control = attach_telemetry_to_trace(
        projection,
        TraceTelemetryRead(observations=(), window_truncated=False))
    assert control.telemetry_status == "not_recorded"
    enriched = attach_telemetry_to_trace(
        projection,
        TraceTelemetryRead(observations=(), window_truncated=True))
    assert enriched.telemetry_status == "partial"
    assert enriched.structural_status == control.structural_status


async def test_non_truncated_complete_history_still_reports_complete() -> None:
    read = TraceTelemetryRead(
        observations=(
            _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini")),),
        window_truncated=False,
    )
    enriched = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"), read)
    assert enriched.telemetry_status == "complete"
    assert enriched.structural_status == "in_progress"


async def test_truncation_adds_no_marker_and_preserves_structure() -> None:
    projection = _single_turn_root("t-1", "a-1")
    read = TraceTelemetryRead(
        observations=(
            _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini")),),
        window_truncated=True,
    )
    enriched = attach_telemetry_to_trace(projection, read)
    assert enriched.telemetry_status == "partial"
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.structural_status == projection.structural_status
    assert enriched.root_task_id == projection.root_task_id
    assert enriched.version == projection.version
    assert enriched.tasks[0].task_id == projection.tasks[0].task_id
    assert (enriched.tasks[0].turns[0].assignment_id
            == projection.tasks[0].turns[0].assignment_id)


async def test_typed_read_boundary_rejects_mistyped_and_mutable_use() -> None:
    with pytest.raises(TypeError):
        TraceTelemetryRead(observations=[  # type: ignore[list-item]
            _obs("t-1", envelope_assignment="a-1")])
    with pytest.raises(TypeError):
        TraceTelemetryRead(observations=("not-an-observation",))  # type: ignore[list-item]
    with pytest.raises(TypeError):
        TraceTelemetryRead(observations=(), window_truncated=1)  # type: ignore[arg-type]
    frozen = TraceTelemetryRead()
    with pytest.raises(AttributeError):
        frozen.window_truncated = True  # type: ignore[misc]
    with pytest.raises(TypeError):
        InMemoryTraceTelemetryReader(window_truncated="yes")  # type: ignore[arg-type]
    fake = InMemoryTraceTelemetryReader(
        (_obs("t-1", envelope_assignment="a-1"),), window_truncated=True)
    assert isinstance(fake, TraceTelemetryReader)
    read = await fake.read_trace_telemetry(["t-1"])
    assert isinstance(read, TraceTelemetryRead)
    assert read.window_truncated is True
    assert len(read.observations) == 1


async def test_no_xlen_second_read_or_pagination_in_reader() -> None:
    import orchestrator.infrastructure.redis_adapter as adapter_module

    source = Path(adapter_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    target = next(
        node for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "read_trace_telemetry"
    )
    client_calls = [
        node for node in ast.walk(target)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(getattr(node.func, "value", None), ast.Attribute)
        and node.func.value.attr == "_client"
    ]
    assert len(client_calls) == 1
    assert client_calls[0].func.attr == "xrevrange"
    target_source = ast.get_source_segment(source, target) or ""
    assert "TRACE_TELEMETRY_READ_LIMIT + 1" in target_source
    assert "rows[:TRACE_TELEMETRY_READ_LIMIT]" in target_source
    assert "xlen" not in target_source.lower()
    assert "xrange(" not in target_source.replace("xrevrange(", "")
    assert "xread(" not in target_source


async def test_truncated_payload_passes_privacy_scans() -> None:
    read = TraceTelemetryRead(
        observations=(
            _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini")),),
        window_truncated=True,
    )
    enriched = attach_telemetry_to_trace(
        _two_turn_root(turn_b={"terminal_status": "completed"}), read)
    payload = enriched.to_dict()
    check_no_credential_bearing_keys(
        payload, "TraceRootProjection", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(payload, "TraceRootProjection")
    allowed = set(TRACE_RESPONSE_ALLOWLIST)
    assert enriched.telemetry_status == "partial"

    def _check(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                assert key in allowed, f"response key {key!r} not allowlisted"
                _check(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                _check(item)

    _check(payload)


# ---------------------------------------------------------------------------
# Attachment authority (requirements 22-31)
# ---------------------------------------------------------------------------


def _attached_single(
    task_id: str = "t-1",
    assignment_id: str = "a-1",
    **turn_overrides: Any,
) -> tuple[TraceRootProjection, TraceTurnProjection]:
    projection = _single_turn_root(task_id, assignment_id, **turn_overrides)
    return projection, projection.tasks[0].turns[0]


async def test_exact_task_and_assignment_attaches() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "complete"
    (attempt,) = turn.telemetry.attempts
    assert (attempt.attempt_index, attempt.provider_name) == (0, "gemini")
    assert enriched.telemetry_status == "complete"


async def test_task_only_evidence_does_not_attach() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.task_id, marker.assignment_id, marker.reason) == (
        "t-1", None, "assignment_absent")
    assert enriched.telemetry_status == "partial"


async def test_turn_only_evidence_does_not_attach() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_turn="turn-1", attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_absent"
    assert marker.assignment_id is None


async def test_unknown_assignment_produces_unrecognized_marker() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_assignment="ghost",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.task_id, marker.assignment_id, marker.reason) == (
        "t-1", "ghost", "assignment_unrecognized")
    assert enriched.telemetry_status == "partial"


async def test_missing_assignment_produces_absent_marker() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_turn="turn-9", attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_absent"
    assert marker.assignment_id is None


async def test_cross_task_assignment_reuse_does_not_cross_attach() -> None:
    task_a = _task("t-a", "root-1", (_turn("t-a", "shared"),),
                   parent_id="root-1")
    task_b = _task("t-b", "root-1", (_turn("t-b", "shared"),),
                   parent_id="root-1")
    root = _task("root-1", "root-1", (), children=("t-a", "t-b"))
    projection = _root("root-1", (root, task_a, task_b))
    obs = _obs("t-b", envelope_assignment="shared",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    by_id = {task.task_id: task for task in enriched.tasks}
    assert by_id["t-a"].turns[0].telemetry is None
    assert by_id["t-b"].turns[0].telemetry is not None
    assert by_id["t-b"].unattached_telemetry == ()


async def test_expired_assignment_id_alone_does_not_attach() -> None:
    projection, _ = _attached_single(
        "t-1", "new-1", expired_assignment_id="old-1")
    obs = _obs("t-1", envelope_assignment="old-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == (
        "old-1", "assignment_unrecognized")


async def test_recovery_turn_attaches_through_required_assignment_id() -> None:
    projection, _ = _attached_single(
        "t-1", "rec-1",
        expired_assignment_id="old-1",
        expired_claim_id="claim-old",
        expired_fencing_epoch=3,
        recovery_decision_id="rec-dec-1",
        disposition="restore_claimable",
        restored_status="resumable",
    )
    obs = _obs("t-1", envelope_assignment="rec-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.expired_assignment_id == "old-1"
    assert enriched.tasks[0].unattached_telemetry == ()


async def test_timeout_unassigned_assignment_can_attach() -> None:
    projection, _ = _attached_single(
        "child-1", "timeout-unassigned-child-1",
        terminal_status="claim_timed_out",
        safe_summary="Child task claim deadline expired before being claimed.",
    )
    obs = _obs("child-1", envelope_assignment="timeout-unassigned-child-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.terminal_status == "claim_timed_out"


async def test_untraced_task_evidence_is_ignored() -> None:
    projection, _ = _attached_single("t-1", "a-1")
    obs = _obs("ghost-task", envelope_assignment="a-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "not_recorded"


# ---------------------------------------------------------------------------
# Envelope versus nested correlation (requirements 32-39)
# ---------------------------------------------------------------------------


async def test_equal_envelope_and_nested_values_attach() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", assignment_id="a-1"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is not None
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "complete"


async def test_envelope_only_values_attach() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_assignment="a-1",
               envelope_turn="turn-1", envelope_kind="initial",
               envelope_version=2,
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is not None
    assert enriched.telemetry_status == "complete"


async def test_nested_only_values_attach() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", attempt=_telem(0, "gemini", assignment_id="a-1"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is not None
    assert enriched.telemetry_status == "complete"


async def test_envelope_and_nested_observations_merge_to_one_turn() -> None:
    projection, _ = _attached_single()
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
                 transition=_trans(0))
    second = _obs("t-1", attempt=_telem(1, "gemini", assignment_id="a-1",
                                        turn_id="turn-merge"),
                  order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.history_status == "complete"
    assert turn.turn_id == "turn-merge"
    assert turn.turn_identity_status is None
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "complete"


async def test_assignment_conflict_is_ambiguous() -> None:
    turn_a = _turn("t-1", "a-1")
    turn_b = _turn("t-1", "a-2")
    projection = _root("t-1", (_task("t-1", "t-1", (turn_a, turn_b)),))
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", assignment_id="a-2"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    assert enriched.tasks[0].turns[1].telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == (None, "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


async def test_turn_id_conflict_excludes_record() -> None:
    projection, _ = _attached_single("t-1", "a-1", turn_id="turn-1",
                                     turn_identity_status=None)
    bad = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", turn_id="turn-other"),
               order=0)
    good = _obs("t-1", envelope_assignment="a-1",
                attempt=_telem(0, "gemini", turn_id="turn-1"),
                order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (bad, good))
    (turn,) = enriched.tasks[0].turns
    assert turn.turn_id == "turn-1"
    assert turn.telemetry is not None
    (attempt,) = turn.telemetry.attempts
    assert attempt.provider_name == "gemini"
    assert turn.telemetry.history_status == "partial"
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == ("a-1", "assignment_ambiguous")


async def test_execution_kind_conflict_excludes_record() -> None:
    projection, _ = _attached_single("t-1", "a-1", execution_kind="initial")
    bad = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", execution_kind="delegated_child"))
    good = _obs("t-1", envelope_assignment="a-1",
                attempt=_telem(0, "gemini"), order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (bad, good))
    (turn,) = enriched.tasks[0].turns
    assert turn.execution_kind == "initial"
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "partial"
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_ambiguous"


async def test_continuation_version_conflict_excludes_record() -> None:
    projection, _ = _attached_single("t-1", "a-1", continuation_version=2)
    bad = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", continuation_version=3))
    good = _obs("t-1", envelope_assignment="a-1",
                attempt=_telem(0, "gemini"), order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (bad, good))
    (turn,) = enriched.tasks[0].turns
    assert turn.continuation_version == 2
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "partial"
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_ambiguous"


async def test_absent_everywhere_classifies_as_absent() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", attempt=_telem(0, "gemini"))
    assert obs.envelope_assignment_id is None
    assert obs.attempt is not None and obs.attempt.assignment_id is None
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == (None, "assignment_absent")


# ---------------------------------------------------------------------------
# Turn-ID behavior (requirements 40-45)
# ---------------------------------------------------------------------------


async def test_authoritative_turn_id_is_preserved() -> None:
    projection, _ = _attached_single("t-1", "a-1", turn_id="turn-1",
                                     turn_identity_status=None)
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", turn_id="turn-1"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.turn_id == "turn-1"
    assert turn.turn_identity_status is None
    assert turn.telemetry is not None


async def test_single_telemetry_turn_id_fills_missing_authoritative() -> None:
    projection, _ = _attached_single("t-1", "a-1")
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini", turn_id="turn-hist"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.turn_id == "turn-hist"
    assert turn.turn_identity_status is None
    assert turn.telemetry is not None
    assert turn.assignment_id == "a-1"


async def test_multiple_telemetry_turn_ids_are_ambiguous() -> None:
    projection, _ = _attached_single("t-1", "a-1")
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini", turn_id="turn-a"))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(1, "gemini", turn_id="turn-b"),
                  order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    assert turn.turn_id is None
    assert turn.turn_identity_status == "not_retained"
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == ("a-1", "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


async def test_ambiguous_turn_ids_keep_safe_turn_less_records() -> None:
    projection, _ = _attached_single("t-1", "a-1")
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini", turn_id="turn-a"))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(1, "gemini", turn_id="turn-b"),
                  order=1, position=(1000, 1))
    third = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini"), order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, second, third))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0]
    assert turn.telemetry.history_status == "partial"
    assert turn.turn_id is None
    assert turn.turn_identity_status == "not_retained"


async def test_absent_telemetry_turn_id_is_allowed() -> None:
    projection, _ = _attached_single("t-1", "a-1", turn_id="turn-1",
                                     turn_identity_status=None)
    obs = _obs("t-1", envelope_assignment="a-1",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.turn_id == "turn-1"
    assert turn.telemetry is not None
    assert enriched.tasks[0].unattached_telemetry == ()


async def test_not_retained_removed_only_on_genuine_fill() -> None:
    filled = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"),
        (_obs("t-1", envelope_assignment="a-1",
              attempt=_telem(0, "gemini", turn_id="turn-x")),),
    )
    assert filled.tasks[0].turns[0].turn_identity_status is None
    unfilled = attach_telemetry_to_trace(
        _single_turn_root("t-1", "a-1"),
        (_obs("t-1", envelope_assignment="a-1",
              attempt=_telem(0, "gemini")),),
    )
    (turn,) = unfilled.tasks[0].turns
    assert turn.turn_id is None
    assert turn.turn_identity_status == "not_retained"
    assert turn.telemetry is not None


# ---------------------------------------------------------------------------
# Attempts and transitions (requirements 46-59)
# ---------------------------------------------------------------------------


def _full_sequence(order: int = 0) -> tuple[TraceTelemetryObservation, ...]:
    return (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
             transition=_trans(0), order=order, position=(1000, order)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(1, "gemini"), order=order + 1,
             position=(1000, order + 1)),
    )


async def test_exact_duplicate_attempt_collapses() -> None:
    projection, _ = _attached_single()
    first, second = _full_sequence()
    duplicate = _obs("t-1", envelope_assignment="a-1",
                     attempt=_telem(0, "cloudflare",
                                    "fallback_eligible_failure"),
                     order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, duplicate, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.history_status == "complete"
    assert enriched.telemetry_status == "complete"


async def test_conflicting_attempt_versions_all_dropped() -> None:
    projection, _ = _attached_single()
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini"))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(0, "cloudflare",
                                 "fallback_eligible_failure"),
                  order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == ("a-1", "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


async def test_conflict_with_safe_remainder_keeps_remainder_partial() -> None:
    projection, _ = _attached_single()
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(1, "gemini"))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(1, "openai", "fallback_eligible_failure"),
                  order=1, position=(1000, 1))
    third = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
                 order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, second, third))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0]
    assert turn.telemetry.history_status == "partial"


async def test_duplicate_index_on_different_assignments_independent() -> None:
    turn_a = _turn("t-1", "a-1")
    turn_b = _turn("t-1", "a-2")
    projection = _root("t-1", (_task("t-1", "t-1", (turn_a, turn_b)),))
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini"))
    second = _obs("t-1", envelope_assignment="a-2",
                  attempt=_telem(0, "cloudflare", "fallback_eligible_failure"))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    assert enriched.tasks[0].turns[0].telemetry is not None
    assert enriched.tasks[0].turns[1].telemetry is not None
    assert enriched.tasks[0].turns[0].telemetry.attempts[0].provider_name == (
        "gemini")
    assert enriched.tasks[0].turns[1].telemetry.attempts[0].provider_name == (
        "cloudflare")
    assert enriched.telemetry_status == "complete"


async def test_exact_duplicate_transition_collapses() -> None:
    projection, _ = _attached_single()
    first, second = _full_sequence()
    duplicate = _obs("t-1", envelope_assignment="a-1",
                     transition=_trans(0), order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, duplicate, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert len(turn.telemetry.fallback_transitions) == 1
    assert turn.telemetry.history_status == "complete"


async def test_conflicting_transitions_all_dropped() -> None:
    projection, _ = _attached_single()
    first, second = _full_sequence()
    conflict = _obs("t-1", envelope_assignment="a-1",
                    transition=_trans(0, reason="timeout"),
                    order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, second, conflict))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.fallback_transitions == ()
    assert turn.telemetry.history_status == "partial"


async def test_deterministic_attempt_ordering() -> None:
    projection, _ = _attached_single()
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(1, "gemini"), order=0, position=(2000, 0))
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
                 transition=_trans(0), order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (second, first))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert [t.attempt_index for t in turn.telemetry.fallback_transitions] == [0]
    assert turn.telemetry.history_status == "complete"


async def test_deterministic_transition_ordering() -> None:
    projection, _ = _attached_single()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "a", "fallback_eligible_failure"),
             order=2, position=(1000, 2)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(2, "c"), order=0, position=(3000, 0)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(1, "b", "fallback_eligible_failure"),
             transition=_trans(1, failed="b", target="c"),
             order=1, position=(2000, 1)),
        _obs("t-1", envelope_assignment="a-1",
             transition=_trans(0, failed="a", target="b"),
             order=3, position=(1000, 3)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.provider_name for a in turn.telemetry.attempts] == ["a", "b", "c"]
    assert [t.attempt_index for t in turn.telemetry.fallback_transitions] == [0, 1]
    assert turn.telemetry.history_status == "complete"


async def test_contiguous_sequence_is_complete() -> None:
    projection, _ = _attached_single()
    enriched = attach_telemetry_to_trace(projection, _full_sequence())
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "complete"
    assert enriched.telemetry_status == "complete"


async def test_attempt_gap_is_partial() -> None:
    projection, _ = _attached_single()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure")),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(2, "gemini"), order=1, position=(1000, 1)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 2]
    assert turn.telemetry.history_status == "partial"
    assert enriched.telemetry_status == "partial"


async def test_orphan_transition_omitted_and_partial() -> None:
    projection, _ = _attached_single()
    first, second = _full_sequence()
    orphan = _obs("t-1", envelope_assignment="a-1",
                  transition=_trans(5, failed="x", target="y"),
                  order=2, position=(1000, 2))
    enriched = attach_telemetry_to_trace(projection, (first, second, orphan))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.fallback_transitions is not None
    assert [t.attempt_index for t in turn.telemetry.fallback_transitions] == [0]
    assert turn.telemetry.history_status == "partial"
    assert enriched.tasks[0].unattached_telemetry == ()


async def test_dangling_transition_omitted_and_partial() -> None:
    projection, _ = _attached_single()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
             transition=_trans(0)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0]
    assert turn.telemetry.fallback_transitions == ()
    assert turn.telemetry.history_status == "partial"


async def test_provider_mismatch_omitted_and_partial() -> None:
    projection, _ = _attached_single()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure")),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(1, "gemini"), order=1, position=(1000, 1)),
        _obs("t-1", envelope_assignment="a-1",
             transition=_trans(0, failed="cloudflare", target="wrong"),
             order=2, position=(1000, 2)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.fallback_transitions == ()
    assert turn.telemetry.history_status == "partial"
    assert enriched.tasks[0].unattached_telemetry == ()


async def test_transition_only_evidence_is_partial_without_empty_object() -> None:
    projection, _ = _attached_single()
    obs = _obs("t-1", envelope_assignment="a-1", transition=_trans(0))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == ("a-1", "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


async def test_no_safe_record_leaves_no_empty_telemetry_object() -> None:
    projection, _ = _attached_single()
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "gemini"))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(0, "openai", "fallback_eligible_failure"),
                  order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_ambiguous"
    assert enriched.telemetry_status == "partial"


# ---------------------------------------------------------------------------
# Unattached markers (requirements 60-66)
# ---------------------------------------------------------------------------


async def test_marker_deduplication() -> None:
    projection, _ = _attached_single()
    first = _obs("t-1", envelope_assignment="ghost",
                 attempt=_telem(0, "gemini"))
    second = _obs("t-1", envelope_assignment="ghost",
                  attempt=_telem(0, "gemini"),
                  order=1, position=(1000, 1))
    enriched = attach_telemetry_to_trace(projection, (first, second))
    assert len(enriched.tasks[0].unattached_telemetry) == 1


async def test_marker_deterministic_ordering() -> None:
    turn_a = _turn("t-1", "a-1")
    task_a = _task("t-1", "root-1", (turn_a,), parent_id="root-1",
                   children=("t-2",))
    task_b = _task("t-2", "root-1", (), parent_id="root-1")
    root = _task("root-1", "root-1", (), children=("t-1",))
    projection = _root("root-1", (root, task_a, task_b), structural="complete")
    observations = (
        _obs("t-2", attempt=_telem(0, "gemini")),
        _obs("t-1", envelope_assignment="z-1", attempt=_telem(0, "gemini"),
             order=1, position=(1000, 1)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini", turn_id="x"),
             order=2, position=(1000, 2)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini", turn_id="y"),
             order=3, position=(1000, 3)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini", turn_id="x"),
             order=4, position=(1000, 4)),
        _obs("t-1", envelope_assignment="q-1",
             attempt=_telem(0, "gemini", assignment_id="r-1"),
             order=5, position=(1000, 5)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    by_id = {task.task_id: task for task in enriched.tasks}
    assert [(m.assignment_id, m.reason) for m in by_id["t-1"].unattached_telemetry] == [
        (None, "assignment_ambiguous"),
        ("a-1", "assignment_ambiguous"),
        ("z-1", "assignment_unrecognized"),
    ]
    assert [(m.assignment_id, m.reason) for m in by_id["t-2"].unattached_telemetry] == [
        (None, "assignment_absent"),
    ]


async def test_assignment_absent_marker() -> None:
    projection, _ = _attached_single()
    enriched = attach_telemetry_to_trace(
        projection, (_obs("t-1", attempt=_telem(0, "gemini")),))
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.task_id == "t-1"
    assert marker.assignment_id is None
    assert marker.reason == "assignment_absent"


async def test_assignment_unrecognized_marker() -> None:
    projection, _ = _attached_single()
    enriched = attach_telemetry_to_trace(
        projection,
        (_obs("t-1", envelope_assignment="nope",
              attempt=_telem(0, "gemini")),),
    )
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.task_id == "t-1"
    assert marker.assignment_id == "nope"
    assert marker.reason == "assignment_unrecognized"


async def test_assignment_ambiguous_marker() -> None:
    turn_a = _turn("t-1", "a-1")
    turn_b = _turn("t-1", "a-2")
    projection = _root("t-1", (_task("t-1", "t-1", (turn_a, turn_b)),))
    enriched = attach_telemetry_to_trace(
        projection,
        (_obs("t-1", envelope_assignment="a-1",
              attempt=_telem(0, "gemini", assignment_id="a-2")),),
    )
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert marker.reason == "assignment_ambiguous"


async def test_marker_remains_content_free() -> None:
    projection, _ = _attached_single()
    enriched = attach_telemetry_to_trace(
        projection,
        (_obs("t-1", envelope_assignment="ghost",
              attempt=_telem(0, "gemini")),),
    )
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert set(marker.to_dict()) <= {"task_id", "assignment_id", "reason"}


async def test_out_of_scope_event_creates_no_marker() -> None:
    projection, _ = _attached_single("t-1", "a-1", terminal_status="completed")
    enriched = attach_telemetry_to_trace(
        projection,
        (_obs("elsewhere", attempt=_telem(0, "gemini")),),
    )
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "aged_out"


# ---------------------------------------------------------------------------
# Telemetry completeness (requirements 67-78)
# ---------------------------------------------------------------------------


def _two_turn_root(**overrides: Any) -> TraceRootProjection:
    turn_a = _turn("t-1", "a-1", **overrides.pop("turn_a", {}))
    turn_b = _turn("t-1", "a-2", **overrides.pop("turn_b", {}))
    assert not overrides
    return _root("t-1", (_task("t-1", "t-1", (turn_a, turn_b)),))


async def test_all_applicable_histories_complete_yields_complete() -> None:
    projection = _two_turn_root()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini")),
        _obs("t-1", envelope_assignment="a-2",
             attempt=_telem(0, "gemini"), order=1, position=(1000, 1)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    assert enriched.telemetry_status == "complete"


async def test_one_partial_history_yields_partial() -> None:
    projection = _two_turn_root()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini")),
        _obs("t-1", envelope_assignment="a-2",
             attempt=_telem(0, "gemini"), order=1, position=(1000, 1)),
        _obs("t-1", envelope_assignment="a-2",
             attempt=_telem(2, "gemini"), order=2, position=(1000, 2)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    assert enriched.tasks[0].turns[0].telemetry.history_status == "complete"
    assert enriched.tasks[0].turns[1].telemetry.history_status == "partial"
    assert enriched.telemetry_status == "partial"


async def test_unattached_marker_yields_partial() -> None:
    projection = _two_turn_root()
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini")),
        _obs("t-1", envelope_assignment="a-2",
             attempt=_telem(0, "gemini"), order=1, position=(1000, 1)),
        _obs("t-1", envelope_assignment="ghost",
             attempt=_telem(0, "gemini"), order=2, position=(1000, 2)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    assert enriched.telemetry_status == "partial"


async def test_all_terminal_missing_yields_aged_out() -> None:
    projection = _two_turn_root(
        turn_a={"terminal_status": "completed"},
        turn_b={"terminal_status": "failed", "failure_code": "EXECUTION_FAILED",
                "safe_summary": "Task execution failed."},
    )
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "aged_out"


async def test_all_nonterminal_missing_yields_not_recorded() -> None:
    projection = _two_turn_root(
        turn_a={"claim_id": "claim-1", "fencing_epoch": 1},
        turn_b={"claim_id": "claim-2", "fencing_epoch": 1},
    )
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "not_recorded"


async def test_mixed_complete_and_aged_out_yields_partial() -> None:
    projection = _two_turn_root(turn_b={"terminal_status": "completed"})
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini")),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    assert enriched.telemetry_status == "partial"


async def test_mixed_complete_and_not_recorded_yields_partial() -> None:
    projection = _two_turn_root(turn_b={"claim_id": "claim-2"})
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "gemini")),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    assert enriched.telemetry_status == "partial"


async def test_pre_assignment_claim_timed_out_alone_yields_not_recorded() -> None:
    projection = _two_turn_root(
        turn_a={"terminal_status": "claim_timed_out",
                "safe_summary": "Child task claim deadline expired before being "
                                "claimed."},
        turn_b={"terminal_status": "claim_timed_out",
                "safe_summary": "Child task claim deadline expired before being "
                                "claimed."},
    )
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "not_recorded"


async def test_no_turns_yields_not_recorded() -> None:
    projection = _root("root-1", (_task("root-1", "root-1", ()),))
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "not_recorded"


async def test_dispatch_failed_without_inference_turn_does_not_age_out() -> None:
    live = _turn("root-1", "assign-live", claim_id="claim-1", fencing_epoch=1)
    root = _task("root-1", "root-1", (live,))
    child = _task("child-1", "root-1", (), parent_id="root-1")
    projection = _root("root-1", (root, child), structural="in_progress")
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "not_recorded"


async def test_uncertain_classification_chooses_not_recorded() -> None:
    projection = _single_turn_root(
        "t-1", "a-1",
        expired_assignment_id="old-1",
        expired_claim_id="claim-old",
        expired_fencing_epoch=2,
        recovery_decision_id="rec-1",
        disposition="restore_claimable",
        restored_status="resumable",
    )
    enriched = attach_telemetry_to_trace(projection, ())
    assert enriched.telemetry_status == "not_recorded"


async def test_structural_status_unchanged_across_telemetry_statuses() -> None:
    complete_seq = _full_sequence()
    scenarios = [
        (_single_turn_root("t-1", "a-1"), (), "not_recorded"),
        (_single_turn_root("t-1", "a-1", terminal_status="completed"),
         (), "aged_out"),
        (_single_turn_root("t-1", "a-1"), complete_seq, "complete"),
        (_single_turn_root(
            "t-1", "a-1",
            terminal_status="claim_timed_out",
            safe_summary="Child task claim deadline expired before being "
                         "claimed."), (), "not_recorded"),
    ]
    for structural in ("in_progress", "complete"):
        for projection, observations, expected in scenarios:
            projection = TraceRootProjection(
                root_task_id=projection.root_task_id,
                structural_status=structural,
                telemetry_status="not_recorded",
                tasks=projection.tasks,
            )
            enriched = attach_telemetry_to_trace(projection, observations)
            assert enriched.structural_status == structural
            assert enriched.telemetry_status == expected


# ---------------------------------------------------------------------------
# Wrapper behavior and read timing (requirements 79-86)
# ---------------------------------------------------------------------------


def _seed_live_task(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    root_id: str | None = None,
    parent_id: str | None = None,
    assignment_id: str = "assign-1",
    status: str = "working",
) -> None:
    root = root_id or task_id
    store.lineages[task_id] = TaskLineage(
        task_id=task_id, root_task_id=root, parent_task_id=parent_id
    )
    store.statuses[task_id] = status
    if parent_id is not None:
        store.children.setdefault(parent_id, set()).add(task_id)
    claim = ActiveClaim(
        task_id=task_id,
        assignment_id=assignment_id,
        claim_id=f"claim-{task_id}",
        root_task_id=root,
        turn_id=f"turn-{task_id}",
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        assigned_capability="research",
        execution_kind="initial",
        fencing_epoch=1,
        proof_digest="a" * 64,
        request_id="req-1",
        claimed_at=TS,
        delivery_expires_at=TS_LATER,
        state="acknowledged",
        acknowledged_at=TS,
        execution_expires_at=TS_LATER,
        continuation_version=None,
    )
    store.claims[task_id] = claim
    store.fences[task_id] = 1


def _wrapper(
    store: InMemoryAuthoritativeTaskStore,
    observations: tuple[TraceTelemetryObservation, ...] = (),
    window_truncated: bool = False,
) -> tuple[AssembleTraceWithTelemetry, InMemoryTraceTelemetryReader]:
    reader = InMemoryTraceTelemetryReader(
        observations, window_truncated=window_truncated)
    assembler = AssembleAuthoritativeTrace(store, store)
    return AssembleTraceWithTelemetry(assembler, reader), reader


async def test_unknown_root_does_not_read_telemetry() -> None:
    store = InMemoryAuthoritativeTaskStore()
    wrapper, reader = _wrapper(store)
    assert await wrapper.execute("no-such-task") is None
    assert reader.reads == []


async def test_child_non_root_failure_does_not_read_telemetry() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="pending")
    _seed_live_task(store, "child-1", root_id="root-1", parent_id="root-1")
    wrapper, reader = _wrapper(store)
    try:
        await wrapper.execute("child-1")
    except TraceNotRootError:
        pass
    else:  # pragma: no cover - fail-closed contract requires the raise
        raise AssertionError("expected TraceNotRootError")
    assert reader.reads == []


async def test_authoritative_inconsistency_does_not_read_telemetry() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="completed")
    wrapper, reader = _wrapper(store)
    try:
        await wrapper.execute("root-1")
    except CorruptAuthoritativeRecordError:
        pass
    else:  # pragma: no cover - fail-closed contract requires the raise
        raise AssertionError("expected CorruptAuthoritativeRecordError")
    assert reader.reads == []


async def test_successful_assembly_reads_telemetry_once() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="working")
    observations = (
        _obs("root-1", envelope_assignment="assign-1",
             attempt=_telem(0, "gemini")),
    )
    wrapper, reader = _wrapper(store, observations)
    enriched = await wrapper.execute("root-1")
    assert enriched is not None
    assert reader.reads == [("root-1",)]
    assert len(reader.reads) == 1
    by_id = {task.task_id: task for task in enriched.tasks}
    assert by_id["root-1"].turns[0].telemetry is not None


async def test_wrapper_reports_partial_on_truncated_window() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="working")
    observations = (
        _obs("root-1", envelope_assignment="assign-1",
             attempt=_telem(0, "gemini")),
    )
    wrapper, reader = _wrapper(
        store, observations, window_truncated=True)
    enriched = await wrapper.execute("root-1")
    assert enriched is not None
    assert reader.reads == [("root-1",)]
    assert len(reader.reads) == 1
    assert enriched.telemetry_status == "partial"
    assert enriched.structural_status == "in_progress"
    assert enriched.tasks[0].turns[0].telemetry is not None


async def test_successful_projection_enriched_immutably() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="working")
    wrapper, _reader = _wrapper(
        store,
        (_obs("root-1", envelope_assignment="assign-1",
              attempt=_telem(0, "gemini")),),
    )
    assert _reader is not None
    before = await AssembleAuthoritativeTrace(store, store).execute("root-1")
    assert before is not None
    before_copy = TraceRootProjection.from_dict(before.to_dict())
    enriched = await wrapper.execute("root-1")
    assert enriched is not before
    assert before == before_copy
    assert before.tasks[0].turns[0].telemetry is None
    assert enriched.tasks[0].turns[0].telemetry is not None
    assert enriched.structural_status == before.structural_status
    assert enriched.root_task_id == before.root_task_id
    assert enriched.version == before.version


class _StubAssembler:
    """Canned authoritative assembler isolating wrapper sequencing."""

    def __init__(self, projection: TraceRootProjection | None) -> None:
        self._projection = projection
        self.executions: list[str] = []

    async def execute(self, root_task_id: str) -> TraceRootProjection | None:
        self.executions.append(root_task_id)
        return self._projection


async def test_root_task_turn_ordering_preserved() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="working")
    wrapper, _ = _wrapper(store, ())
    enriched = await wrapper.execute("root-1")
    assert enriched is not None
    assert [task.task_id for task in enriched.tasks] == ["root-1"]
    child_b = _task("child-b", "root-1", (_turn("child-b", "assign-b"),),
                    parent_id="root-1")
    child_a = _task("child-a", "root-1", (_turn("child-a", "assign-a"),),
                    parent_id="root-1")
    root = _task("root-1", "root-1", (_turn("root-1", "assign-root"),),
                 children=("child-b", "child-a"))
    canned = _root("root-1", (root, child_b, child_a))
    stub = _StubAssembler(canned)
    reader = InMemoryTraceTelemetryReader(())
    ordered = await AssembleTraceWithTelemetry(stub, reader).execute("root-1")
    assert ordered is not None
    assert [task.task_id for task in ordered.tasks] == [
        "root-1", "child-b", "child-a"]
    assert stub.executions == ["root-1"]
    assert reader.reads == [("root-1", "child-b", "child-a")]
    projection = _two_turn_root()
    reordered = attach_telemetry_to_trace(
        projection,
        (_obs("t-1", envelope_assignment="a-2",
              attempt=_telem(0, "gemini")),),
    )
    assert [turn.assignment_id for turn in reordered.tasks[0].turns] == [
        "a-1", "a-2"]
    assert reordered.tasks[0].turns[0].telemetry is None
    assert reordered.tasks[0].turns[1].telemetry is not None


# ---------------------------------------------------------------------------
# Recovery and reassignment (requirements 88-92)
# ---------------------------------------------------------------------------


def _recovery_root() -> TraceRootProjection:
    retired = _turn(
        "t-1", "assign-old",
        expired_assignment_id="assign-older",
        expired_claim_id="claim-older",
        expired_fencing_epoch=4,
        recovery_decision_id="rec-1",
        disposition="restore_claimable",
        restored_status="resumable",
        terminal_status="failed",
        failure_code="EXECUTION_FAILED",
        safe_summary="Task execution failed.",
    )
    live = _turn(
        "t-1", "assign-new", claim_id="claim-new", fencing_epoch=5,
        turn_id="turn-live", turn_identity_status=None,
    )
    return _root("t-1", (_task("t-1", "t-1", (retired, live)),))


async def test_stale_retired_assignment_attaches_only_to_matching_turn() -> None:
    projection = _recovery_root()
    obs = _obs("t-1", envelope_assignment="assign-old",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    retired, live = enriched.tasks[0].turns
    assert retired.telemetry is not None
    assert live.telemetry is None
    assert enriched.tasks[0].unattached_telemetry == ()


async def test_stale_unknown_assignment_becomes_marker() -> None:
    projection = _recovery_root()
    obs = _obs("t-1", envelope_assignment="assign-ghost",
               attempt=_telem(0, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    assert enriched.tasks[0].turns[1].telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == (
        "assign-ghost", "assignment_unrecognized")


async def test_later_assignment_does_not_absorb_earlier_telemetry() -> None:
    projection = _recovery_root()
    obs = _obs("t-1", envelope_assignment="assign-old",
               attempt=_telem(3, "gemini"))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    retired, live = enriched.tasks[0].turns
    assert retired.telemetry is not None
    assert [a.attempt_index for a in retired.telemetry.attempts] == [3]
    assert live.telemetry is None


async def test_recovered_assignment_indices_are_independent() -> None:
    projection = _recovery_root()
    observations = (
        _obs("t-1", envelope_assignment="assign-old",
             attempt=_telem(0, "gemini")),
        _obs("t-1", envelope_assignment="assign-new",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
             order=1, position=(1000, 1)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    retired, live = enriched.tasks[0].turns
    assert retired.telemetry is not None
    assert retired.telemetry.attempts[0].provider_name == "gemini"
    assert live.telemetry is not None
    assert live.telemetry.attempts[0].provider_name == "cloudflare"


async def test_conflicting_historical_turn_ids_remain_partial() -> None:
    retired = _turn("t-1", "assign-old")
    live = _turn("t-1", "assign-new")
    projection = _root("t-1", (_task("t-1", "t-1", (retired, live)),))
    observations = (
        _obs("t-1", envelope_assignment="assign-old",
             attempt=_telem(0, "gemini", turn_id="hist-a")),
        _obs("t-1", envelope_assignment="assign-old",
             attempt=_telem(1, "gemini", turn_id="hist-b"),
             order=1, position=(1000, 1)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    retired_turn, live_turn = enriched.tasks[0].turns
    assert retired_turn.telemetry is None
    assert retired_turn.turn_id is None
    assert retired_turn.turn_identity_status == "not_retained"
    assert live_turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == (
        "assign-old", "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


# ---------------------------------------------------------------------------
# Privacy (requirements 93-102)
# ---------------------------------------------------------------------------


async def test_agent_event_detail_poison_absent() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 detail="Completed: top secret prompt",
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert not hasattr(obs, "detail")
    enriched = attach_telemetry_to_trace(_single_turn_root("t-1", "a-1"), (obs,))
    payload = enriched.to_dict()
    check_no_credential_bearing_keys(
        payload, "TraceRootProjection", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(payload, "TraceRootProjection")

    def _walk(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                assert key != "detail", "detail leaked into payload"
                assert item != "Completed: top secret prompt"
                _walk(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                _walk(item)

    _walk(payload)


async def test_prompt_output_evidence_source_poison_absent() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 prompt="secret prompt", output="secret output",
                 evidence="secret evidence", source="secret-source",
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    for name in ("prompt", "output", "evidence", "source", "sources",
                 "content", "metadata"):
        assert not hasattr(obs, name), name
    enriched = attach_telemetry_to_trace(_single_turn_root("t-1", "a-1"), (obs,))
    payload = enriched.to_dict()
    reject_forbidden_trace_fields(payload, "TraceRootProjection")
    text = json.dumps(payload)
    for secret in ("secret prompt", "secret output", "secret evidence"):
        assert secret not in text


async def test_principal_proof_credential_poison_rejected() -> None:
    with pytest.raises((TypeError, ValueError)):
        TraceTurnProjection(  # type: ignore[call-arg]
            task_id="t-1", assignment_id="a-1",
            turn_identity_status="not_retained",
            runtime_principal_id="principal-1",
        )
    payload = {"task_id": "t-1", "detail": "x"}
    with pytest.raises(ValueError):
        reject_forbidden_trace_fields(payload, "TraceTurnTelemetry")
    projection = _single_turn_root("t-1", "a-1")
    enriched = attach_telemetry_to_trace(projection, _full_sequence())
    check_no_credential_bearing_keys(
        enriched.to_dict(), "attach_telemetry_to_trace",
        max_depth=TRACE_MAX_NESTING_DEPTH)


async def test_model_token_status_code_finish_reason_absent() -> None:
    attempt = _telem(
        0, "cloudflare", "fallback_eligible_failure",
        failure="timeout", model_name="secret-model",
        input_tokens=10, output_tokens=20, total_tokens=30,
        finish_reason="stop", status_code=500,
        turn_id="turn-x", assignment_id="a-1",
        execution_kind="initial", continuation_version=2,
    )
    projection = _single_turn_root("t-1", "a-1")
    enriched = attach_telemetry_to_trace(
        projection, (_obs("t-1", envelope_assignment="a-1", attempt=attempt),))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    (record,) = turn.telemetry.attempts
    assert set(record.to_dict()) == {
        "attempt_index", "provider_name", "status", "latency_ms",
        "failure_reason",
    }
    assert turn.turn_id == "turn-x"


async def test_raw_event_and_operational_dictionaries_absent() -> None:
    projection, _ = _attached_single()
    enriched = attach_telemetry_to_trace(projection, _full_sequence())
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    for attempt in turn.telemetry.attempts:
        assert set(attempt.to_dict()) <= {
            "attempt_index", "provider_name", "status", "latency_ms",
            "failure_reason",
        }
    for transition in turn.telemetry.fallback_transitions:
        assert set(transition.to_dict()) == {
            "attempt_index", "failed_provider", "target_provider", "reason",
        }


async def test_tool_telemetry_absent_from_payload() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 tool_execution_telemetry={
                     "tool_name": "search", "agent_id": "a", "call_id": "c",
                     "duration_ms": 1.0, "outcome": "failed",
                     "argument_size_bytes": 1, "result_size_bytes": 2,
                     "error_code": "timeout",
                 },
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    enriched = attach_telemetry_to_trace(_single_turn_root("t-1", "a-1"), (obs,))
    text = json.dumps(enriched.to_dict())
    assert "tool_execution_telemetry" not in text
    assert "argument_size_bytes" not in text


async def test_routing_dictionaries_absent_from_payload() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 routing_decision={"rationale": "secret why",
                                   "candidates_evaluated": ["x"]},
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    enriched = attach_telemetry_to_trace(_single_turn_root("t-1", "a-1"), (obs,))
    text = json.dumps(enriched.to_dict())
    assert "rationale" not in text
    assert "candidates_evaluated" not in text
    assert "routing_decision" not in text


async def test_deep_telemetry_poison_rejected_at_valid_nesting() -> None:
    nested = _attempt_payload(0)
    nested["detail"] = "poison"
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 inference_telemetry=nested)]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.attempt is None
    projection = _single_turn_root("t-1", "a-1")
    enriched = attach_telemetry_to_trace(projection, (obs,))
    assert enriched.tasks[0].turns[0].telemetry is None
    assert json.dumps(enriched.to_dict()).count("poison") == 0
    text = json.dumps(enriched.to_dict())
    assert "detail" not in text


async def test_final_payload_passes_credential_and_denylist_scans() -> None:
    projection = _two_turn_root(turn_b={"terminal_status": "completed"})
    observations = (
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
             transition=_trans(0)),
        _obs("t-1", envelope_assignment="a-1",
             attempt=_telem(1, "gemini"),
             order=1, position=(1000, 1)),
        _obs("t-1", envelope_assignment="ghost",
             attempt=_telem(0, "gemini"), order=2, position=(1000, 2)),
    )
    enriched = attach_telemetry_to_trace(projection, observations)
    payload = enriched.to_dict()
    check_no_credential_bearing_keys(
        payload, "TraceRootProjection", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(payload, "TraceRootProjection")


async def test_every_response_key_remains_allowlisted() -> None:
    projection = _two_turn_root(turn_b={"terminal_status": "completed"})
    enriched = attach_telemetry_to_trace(projection, _full_sequence())
    allowed = set(TRACE_RESPONSE_ALLOWLIST)
    payload = enriched.to_dict()

    def _check(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                assert key in allowed, f"response key {key!r} not allowlisted"
                _check(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                _check(item)

    _check(payload)


# ---------------------------------------------------------------------------
# Regression and scope (requirements 103-108)
# ---------------------------------------------------------------------------


async def test_increment_2_projection_without_telemetry_unchanged() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_live_task(store, "root-1", status="working")
    projection = await AssembleAuthoritativeTrace(store, store).execute("root-1")
    assert projection is not None
    assert projection.telemetry_status == "not_recorded"
    assert projection.structural_status == "in_progress"
    for task in projection.tasks:
        for turn in task.turns:
            assert turn.telemetry is None
        assert task.unattached_telemetry == ()


async def test_increment_3a_contracts_unchanged() -> None:
    from agent_contracts import (
        TRACE_CONTRACT_VERSION,
        TraceFallbackTransition,
        TraceInferenceAttempt,
        TraceTurnTelemetry,
        validate_turn_telemetry_coverage,
    )
    assert TRACE_CONTRACT_VERSION == 1
    assert compute_root_telemetry_status(["complete"]) == "complete"
    assert compute_root_telemetry_status(["partial"]) == "partial"
    assert validate_turn_telemetry_coverage("no_inference_path") == (
        "no_inference_path")
    attempt = TraceInferenceAttempt(
        attempt_index=0, provider_name="gemini", status="succeeded",
        latency_ms=1.0)
    assert TraceTurnTelemetry(
        attempts=(attempt,), fallback_transitions=(),
        history_status="complete").history_status == "complete"
    transition = TraceFallbackTransition(
        attempt_index=0, failed_provider="a", target_provider="b",
        reason="timeout")
    assert transition.reason == "timeout"


async def test_existing_inference_history_behavior_unchanged() -> None:
    from orchestrator.application.inference_history import (
        TaskEventObservation,
        project_task_inference_history,
    )
    assert TaskEventObservation is not None
    task_id = "task-history-smoke"
    attempt = _telem(0, "gemini")
    observations = [
        TaskEventObservation(
            event_id="1-0", task_id=task_id, stream_position=(1, 0),
            stream_order=0, state="working", inference_telemetry=attempt,
            fallback_transition=None, is_terminal_lifecycle=False,
            is_terminal_error=False, is_malformed=False,
        )
    ]
    result = project_task_inference_history(
        task_id, observations, task_exists_durable=True, task_completed=True)
    assert result is not None
    assert result["history_status"] == "complete"
    assert result["final_status"] == "succeeded"


def _module_references(module_name: str) -> tuple[set[str], set[str], set[str]]:
    import orchestrator.application.trace_telemetry as first
    import orchestrator.application.trace_with_telemetry as second

    module = {"trace_telemetry": first, "trace_with_telemetry": second}[module_name]
    tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
    names: set[str] = set()
    attrs: set[str] = set()
    calls: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            attrs.add(node.attr)
        elif isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name):
                calls.add(func.id)
            elif isinstance(func, ast.Attribute):
                calls.add(func.attr)
    return names, attrs, calls


async def test_no_writer_store_index_or_lifecycle_write() -> None:
    for module_name in ("trace_telemetry", "trace_with_telemetry"):
        names, attrs, calls = _module_references(module_name)
        for called in calls:
            lowered = called.lower()
            assert not lowered.startswith(
                ("save_", "register_", "update_", "complete_", "resolve_",
                 "transition_", "cancel_", "evaluate_", "accept_",
                 "materialize_", "record_", "dispatch", "enqueue", "publish",
                 "xadd", "set_", "sadd", "delete")
            ), f"{module_name} calls {called!r}"
        for forbidden in ("writer", "trace_store", "snapshot", "transaction",
                          "generation_counter", "lock", "xread", "xgroup",
                          "scan", "keys"):
            assert forbidden not in names, f"{module_name} names {forbidden!r}"
            assert forbidden not in attrs, f"{module_name} attrs {forbidden!r}"


async def test_no_new_redis_command_key_acl_or_replay() -> None:
    template = (Path(__file__).resolve().parent.parent
                / "infrastructure" / "redis" / "users.acl.template")
    text = template.read_text(encoding="utf-8")
    assert text.count("+xrevrange") == 1
    assert "+xread" not in text and "+xrange" not in text
    assert "agent.events" in text
    await test_reader_requires_no_acl_or_replay_change()


async def test_attach_rejects_mistyped_inputs_and_duplicate_assignments() -> None:
    with pytest.raises(TypeError):
        attach_telemetry_to_trace("nope", ())  # type: ignore[arg-type]
    projection = _single_turn_root("t-1", "a-1")
    with pytest.raises(TypeError):
        attach_telemetry_to_trace(projection, ("nope",))  # type: ignore[list-item]
    dup_turn = _turn("t-1", "a-1")
    dup_projection = _root("t-1", (_task("t-1", "t-1", (dup_turn, dup_turn)),))
    with pytest.raises(CorruptAuthoritativeRecordError):
        attach_telemetry_to_trace(dup_projection, ())


async def test_matching_kind_version_and_turn_corroborate() -> None:
    projection = _single_turn_root(
        "t-1", "a-1", execution_kind="initial", continuation_version=2,
        turn_id="turn-1", turn_identity_status=None)
    obs = _obs("t-1", envelope_assignment="a-1", envelope_turn="turn-1",
               envelope_kind="initial", envelope_version=2,
               attempt=_telem(0, "gemini", turn_id="turn-1",
                              assignment_id="a-1", execution_kind="initial",
                              continuation_version=2))
    enriched = attach_telemetry_to_trace(projection, (obs,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert turn.telemetry.history_status == "complete"
    assert turn.execution_kind == "initial"
    assert turn.continuation_version == 2
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "complete"


async def test_malformed_taint_keeps_safe_remainder_partial_without_marker() -> None:
    projection = _single_turn_root("t-1", "a-1")
    first = _obs("t-1", envelope_assignment="a-1",
                 attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
                 transition=_trans(0))
    second = _obs("t-1", envelope_assignment="a-1",
                  attempt=_telem(1, "gemini"),
                  event_id="bogus-id", position=(0, 0), order=1,
                  malformed=True)
    enriched = attach_telemetry_to_trace(projection, (first, second))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is not None
    assert [a.attempt_index for a in turn.telemetry.attempts] == [0, 1]
    assert turn.telemetry.history_status == "partial"
    assert enriched.tasks[0].unattached_telemetry == ()
    assert enriched.telemetry_status == "partial"


async def test_malformed_relevant_record_with_known_assignment_marks_partial() -> None:
    projection = _single_turn_root("t-1", "a-1")
    malformed = _obs("t-1", envelope_assignment="a-1", malformed=True,
                     position=(1000, 0), order=0)
    enriched = attach_telemetry_to_trace(projection, (malformed,))
    (turn,) = enriched.tasks[0].turns
    assert turn.telemetry is None
    (marker,) = enriched.tasks[0].unattached_telemetry
    assert (marker.assignment_id, marker.reason) == ("a-1", "assignment_ambiguous")
    assert enriched.telemetry_status == "partial"


async def test_reader_handles_invalid_envelope_and_nested_correlation() -> None:
    rows = [_row("1000-0", task_id="t-1", assignment_id="a-1",
                 continuation_version="abc",
                 inference_telemetry=_attempt_payload(0))]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.envelope_continuation_version is None
    assert obs.attempt is not None
    payload = _attempt_payload(0)
    payload["turn_id"] = 123
    rows = [_row("1001-0", task_id="t-1", assignment_id="a-1",
                 inference_telemetry=payload)]
    gateway = _gateway(rows)
    (obs,) = (await gateway.read_trace_telemetry(["t-1"])).observations
    assert obs.is_malformed is True
    assert obs.attempt is None


async def test_reader_empty_scope_returns_without_io() -> None:
    gateway = _gateway([_row("1000-0", task_id="t-1",
                             inference_telemetry=_attempt_payload(0))])
    empty = await gateway.read_trace_telemetry([])
    assert isinstance(empty, TraceTelemetryRead)
    assert empty.observations == ()
    assert empty.window_truncated is False
    assert gateway._client.calls == []
    with pytest.raises(TypeError):
        await gateway.read_trace_telemetry("t-1")  # type: ignore[arg-type]


async def test_wrapper_rejects_bad_input() -> None:
    store = InMemoryAuthoritativeTaskStore()
    wrapper, _ = _wrapper(store)
    with pytest.raises(ValueError):
        await wrapper.execute("   ")
    with pytest.raises(ValueError):
        AssembleTraceWithTelemetry(None, InMemoryTraceTelemetryReader())  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        AssembleTraceWithTelemetry(
            AssembleAuthoritativeTrace(store, store), None)  # type: ignore[arg-type]


async def test_no_route_authorization_ui_or_increment_4_work() -> None:
    import orchestrator.application.trace_telemetry as first
    import orchestrator.application.trace_with_telemetry as second

    for module in (first, second):
        source = Path(module.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        names: set[str] = set()
        attrs: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                names.add(node.id)
            elif isinstance(node, ast.Attribute):
                attrs.add(node.attr)
        for forbidden in ("presentation", "FastAPI", "APIRouter",
                          "get_current_runtime_principal", "trace_reader",
                          "console"):
            assert forbidden not in names, f"{module.__name__} names {forbidden!r}"
            assert forbidden not in attrs, f"{module.__name__} attrs {forbidden!r}"
        assert "/trace" not in source
        assert "Increment 4" not in source
    names, _, _ = _module_references("trace_with_telemetry")
    assert "AssembleAuthoritativeTrace" in names
    assert "attach_telemetry_to_trace" in names
