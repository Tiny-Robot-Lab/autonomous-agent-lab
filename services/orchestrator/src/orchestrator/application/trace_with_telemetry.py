"""Wrapper query attaching bounded telemetry to an authoritative trace.

Issue #36 Increment 3B, inert. Sequencing per the frozen decision:

1. invoke the accepted authoritative assembler;
2. if the task is unknown, non-root, or structural assembly fails,
   do not read telemetry;
3. after successful authoritative assembly and final reread, collect
   the exact authoritative task and assignment scope from the
   projection;
4. read one bounded normalized observation window once, with
   truncation detected on the same single read;
5. attach using the pure deterministic function, which reports a
   truncated window as partial root telemetry status;
6. reconstruct immutable trace contracts and rerun privacy checks.

The wrapper adds no route, no authorization wiring, no store,
index, writer, lock, transaction, generation counter, snapshot, or
durable state. Events appended after the bounded read belong to a
future trace request. A truncated window never reports complete:
the unread retained prefix may hold evidence for any traced task.
"""

from __future__ import annotations

from agent_contracts import TraceRootProjection

from orchestrator.application.ports import TraceTelemetryReader
from orchestrator.application.trace_assembly import AssembleAuthoritativeTrace
from orchestrator.application.trace_telemetry import attach_telemetry_to_trace


class AssembleTraceWithTelemetry:
    """Assemble an authoritative trace enriched with bounded telemetry.

    Depends on :class:`AssembleAuthoritativeTrace` for the accepted
    structural projection (including its complete final reread) and
    on :class:`TraceTelemetryReader` for the narrow read-only
    operational seam. Read-only: exposes no mutation capability and
    performs exactly one bounded telemetry read per successful
    assembly, never a telemetry reread.
    """

    def __init__(
        self,
        assembler: AssembleAuthoritativeTrace,
        telemetry_reader: TraceTelemetryReader,
    ) -> None:
        if assembler is None:
            raise ValueError("assembler must not be None")
        if telemetry_reader is None:
            raise ValueError("telemetry_reader must not be None")
        self._assembler = assembler
        self._telemetry_reader = telemetry_reader

    async def execute(self, root_task_id: str) -> TraceRootProjection | None:
        """Assemble and enrich the trace for one root task.

        Returns ``None`` for an unknown root without reading
        telemetry. Propagates non-root and authoritative fail-closed
        errors without reading telemetry. Reads telemetry exactly
        once after a successful authoritative projection and returns
        the enriched immutable projection.
        """
        if not isinstance(root_task_id, str) or not root_task_id.strip():
            raise ValueError("root_task_id must be a non-empty string")
        clean_root = root_task_id.strip()
        projection = await self._assembler.execute(clean_root)
        if projection is None:
            return None
        scope = [task.task_id for task in projection.tasks]
        read = await self._telemetry_reader.read_trace_telemetry(scope)
        return attach_telemetry_to_trace(projection, read)
