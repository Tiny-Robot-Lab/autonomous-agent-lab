"""Authorized observational trace read seam (Issue #36, Increment 4).

Governed by ADR-0013 (Accepted, Decision 4) and the frozen Increment 4
decisions D1-D5:

- The seam requires a :class:`RuntimePrincipal`, rejects missing or
  inactive principals with :class:`UnauthorizedPrincipalError`, and
  rejects principals without the exact ``trace_reader`` capability with
  :class:`CapabilityMismatchError`.
- Bearer authentication (``get_current_runtime_principal``) happens in
  presentation before this seam; execution capabilities, assignment
  ownership, ``recovery_operator``, and ``wave_cancel_operator`` grant no
  trace access; no assignment proof is required or inspected.
- The seam performs no trace assembly itself: it delegates exactly once
  to the merged :class:`AssembleTraceWithTelemetry` wrapper and returns
  its ``TraceRootProjection | None`` result unchanged.
- It performs no serialization, no presentation mapping, and no
  mutation. The presentation endpoint maps exceptions to fixed safe
  strings and never exposes ``str(exc)``.
"""

from __future__ import annotations

from agent_contracts import TraceRootProjection

from orchestrator.application.ports import CapabilityMismatchError
from orchestrator.application.trace_with_telemetry import (
    AssembleTraceWithTelemetry,
)
from orchestrator.application.use_cases import UnauthorizedPrincipalError
from orchestrator.domain.principal import RuntimePrincipal


class GetTaskTrace:
    """Authorized read seam for the operator trace endpoint.

    Depends on :class:`AssembleTraceWithTelemetry` for the accepted
    structural projection plus bounded telemetry attachment. Read-only:
    exposes no mutation capability and performs no assembly itself.
    """

    def __init__(self, assembler: AssembleTraceWithTelemetry) -> None:
        if assembler is None:
            raise ValueError("GetTaskTrace requires an AssembleTraceWithTelemetry")
        self._assembler = assembler

    async def execute(
        self,
        principal: RuntimePrincipal | None,
        root_task_id: str,
    ) -> TraceRootProjection | None:
        """Return the enriched trace for one root task, or ``None`` if unknown.

        Rejects a missing or inactive principal with
        :class:`UnauthorizedPrincipalError` and a principal lacking the
        exact ``trace_reader`` capability with
        :class:`CapabilityMismatchError`, before any trace read.
        Delegates exactly once to the merged wrapper otherwise.
        """
        if principal is None or not principal.active:
            raise UnauthorizedPrincipalError("Principal is invalid or inactive")
        if not principal.has_capability("trace_reader"):
            raise CapabilityMismatchError(
                f"Principal '{principal.principal_id}' is not authorized "
                "for capability 'trace_reader'"
            )
        return await self._assembler.execute(root_task_id)
