"""Authorized operator read seams for trace-v2 and the Execution Story (ES-3).

Governed by ADR-0017 and its ES-3 addendum. Two thin seams, one assembly each:

- :class:`GetTaskTraceV2` returns the structural trace-v2 projection.
- :class:`GetExecutionStory` returns the closed-template Execution Story
  generated on the server from that same projection by the pure
  ``build_execution_story``.

Both apply the trace-v1 authorization rules unchanged: a missing or inactive
principal is :class:`UnauthorizedPrincipalError`, and a principal without the
exact ``trace_reader`` capability is :class:`CapabilityMismatchError`, both
before any read. Bearer authentication happens in presentation. Execution
capabilities, assignment ownership and the operator capabilities grant no
access, and no assignment proof is read.

Each performs exactly one authoritative v2 assembly per request, through the
existing assembler and its complete final reread. Neither reads telemetry
(trace-v2 and the story are structural only, ADR-0017 addendum T1), opens a
second reader, keeps state or serializes anything. Serialization and error
mapping belong to presentation.
"""

from __future__ import annotations

from agent_contracts import (
    ExecutionStory,
    TraceRootProjectionV2,
    build_execution_story,
)

from orchestrator.application.ports import CapabilityMismatchError
from orchestrator.application.trace_assembly_v2 import AssembleAuthoritativeTraceV2
from orchestrator.application.use_cases import UnauthorizedPrincipalError
from orchestrator.domain.principal import RuntimePrincipal
from orchestrator.domain.task import CorruptAuthoritativeRecordError


def _require_trace_reader(principal: RuntimePrincipal | None) -> None:
    if principal is None or not principal.active:
        raise UnauthorizedPrincipalError("Principal is invalid or inactive")
    if not principal.has_capability("trace_reader"):
        raise CapabilityMismatchError(
            f"Principal '{principal.principal_id}' is not authorized "
            "for capability 'trace_reader'"
        )


class GetTaskTraceV2:
    """Authorized read seam for the structural trace-v2 projection."""

    def __init__(self, assembler: AssembleAuthoritativeTraceV2) -> None:
        if assembler is None:
            raise ValueError("GetTaskTraceV2 requires an AssembleAuthoritativeTraceV2")
        self._assembler = assembler

    async def execute(
        self,
        principal: RuntimePrincipal | None,
        root_task_id: str,
    ) -> TraceRootProjectionV2 | None:
        """Return the v2 projection for one root task, or ``None`` if unknown.

        Authorization runs before any read. Raises what the assembler raises.
        """
        _require_trace_reader(principal)
        return await self._assembler.execute(root_task_id)


class GetExecutionStory:
    """Authorized read seam for the server-generated Execution Story."""

    def __init__(self, assembler: AssembleAuthoritativeTraceV2) -> None:
        if assembler is None:
            raise ValueError("GetExecutionStory requires an AssembleAuthoritativeTraceV2")
        self._assembler = assembler

    async def execute(
        self,
        principal: RuntimePrincipal | None,
        root_task_id: str,
    ) -> ExecutionStory | None:
        """Return the story for one root task, or ``None`` if unknown.

        Authorization runs before any read. The story is built from the one
        validated projection of this request. A failure of the pure engine on
        a validated projection is an authoritative-record problem, not a
        client input error, so it is raised as
        :class:`CorruptAuthoritativeRecordError` rather than a bare
        ``ValueError`` or ``TypeError`` (which presentation maps to 400).
        """
        _require_trace_reader(principal)
        projection = await self._assembler.execute(root_task_id)
        if projection is None:
            return None
        try:
            return build_execution_story(projection)
        except (ValueError, TypeError) as exc:
            raise CorruptAuthoritativeRecordError(
                f"Execution story for root task '{projection.root_task_id}' "
                "could not be built from the validated projection"
            ) from exc
