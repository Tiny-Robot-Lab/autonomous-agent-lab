"""Structural trace-v2 assembly seam (ADR-0017, ES-2).

Projects the already validated and reread evidence of the existing single
authoritative assembler into the inert trace-v2 contract. It is structural
only:

- No read of its own. The only reads are the assembler's, in the assembler's
  order, followed by its complete final reread (ADR-0017 section 5a).
- No telemetry. ``telemetry_status`` stays ``not_recorded`` (the assembler's
  value), which means telemetry was not read. It does not show that none
  occurred. Attaching telemetry to v2 is separate, later work.
- No shared v1 validation change. The checks below run only here.
- No route, credential or response mapping. Activation is ES-3.

Field sources (ADR-0017 section 3): ``lifecycle_status`` from the stored task
status, barrier policy and threshold from the accepted wave, resolution from
the resolved wave.

Every inconsistency becomes :class:`CorruptAuthoritativeRecordError`. A raw
``ValueError`` or ``TypeError`` from a v2 constructor would otherwise be
mapped by the endpoint to a client-input 400 for what is an authoritative
record fault. Genuine input errors (an empty root ID, a task that is not a
root) are raised by the assembler before projection and are left alone.
"""

from __future__ import annotations

from agent_contracts import (
    TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION,
    AcceptedDelegationWave,
    BarrierPolicy,
    ResolvedDelegationWave,
    TraceRootProjection,
    TraceRootProjectionV2,
    TraceTaskProjection,
    TraceTaskProjectionV2,
    TraceWaveV2,
)

from orchestrator.domain.task import CorruptAuthoritativeRecordError

from .trace_assembly import AssembleAuthoritativeTrace, TraceV2Evidence


def _fail(message: str) -> CorruptAuthoritativeRecordError:
    return CorruptAuthoritativeRecordError(message)


def _threshold(
    wave: AcceptedDelegationWave | ResolvedDelegationWave,
) -> tuple[str, tuple[int, int] | None, int | None]:
    fraction = wave.required_success_fraction
    return (
        wave.barrier_policy,
        None if fraction is None else (fraction.numerator, fraction.denominator),
        wave.required_success_count,
    )


def _project_wave(
    accepted: AcceptedDelegationWave,
    resolved: ResolvedDelegationWave | None,
    root_status: str,
) -> TraceWaveV2:
    """Build the root wave after the v2-only agreement and pair checks."""
    if resolved is not None and _threshold(accepted) != _threshold(resolved):
        raise _fail(
            f"Accepted and resolved wave '{accepted.wave_id}' for task "
            f"'{accepted.parent_task_id}' disagree on barrier policy or "
            "threshold"
        )
    resolution = None if resolved is None else resolved.resolution
    allowed = TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION.get(resolution)
    if allowed is None or root_status not in allowed:
        raise _fail(
            f"Wave resolution {resolution!r} for task "
            f"'{accepted.parent_task_id}' is not valid with recorded "
            f"lifecycle status '{root_status}'"
        )
    if accepted.barrier_policy == BarrierPolicy.WAIT_ALL.value:
        return TraceWaveV2(barrier_policy=accepted.barrier_policy, resolution=resolution)
    return TraceWaveV2(
        barrier_policy=accepted.barrier_policy,
        resolution=resolution,
        required_success_fraction=accepted.required_success_fraction,
        required_success_count=accepted.required_success_count,
    )


def _project_task(
    task: TraceTaskProjection,
    evidence: TraceV2Evidence,
    wave: TraceWaveV2 | None,
) -> TraceTaskProjectionV2:
    status = evidence.lifecycle_status_by_task.get(task.task_id)
    if status is None:
        raise _fail(f"No stored lifecycle status for traced task '{task.task_id}'")
    return TraceTaskProjectionV2(
        task_id=task.task_id,
        root_task_id=task.root_task_id,
        lifecycle_status=status,
        parent_task_id=task.parent_task_id,
        child_task_ids=task.child_task_ids,
        turns=task.turns,
        routing=task.routing,
        unattached_telemetry=task.unattached_telemetry,
        wave=wave,
    )


def project_trace_v2(evidence: TraceV2Evidence) -> TraceRootProjectionV2:
    """Project validated, reread evidence into the trace-v2 contract.

    Pure and deterministic: it reads nothing and keeps no state.
    """
    candidate: TraceRootProjection = evidence.candidate
    root_id = candidate.root_task_id
    if evidence.accepted_wave is None and evidence.resolved_wave is not None:
        raise _fail(f"Resolved wave without an accepted wave for task '{root_id}'")
    try:
        wave = None
        if evidence.accepted_wave is not None:
            root_status = evidence.lifecycle_status_by_task.get(root_id)
            if root_status is None:
                raise _fail(f"No stored lifecycle status for root task '{root_id}'")
            wave = _project_wave(
                evidence.accepted_wave, evidence.resolved_wave, root_status
            )
        tasks = tuple(
            _project_task(task, evidence, wave if task.task_id == root_id else None)
            for task in candidate.tasks
        )
        return TraceRootProjectionV2(
            root_task_id=root_id,
            structural_status=candidate.structural_status,
            telemetry_status=candidate.telemetry_status,
            tasks=tasks,
        )
    except CorruptAuthoritativeRecordError:
        raise
    except (ValueError, TypeError) as exc:
        raise _fail(
            f"Trace-v2 projection for root task '{root_id}' is inconsistent "
            "with authoritative records"
        ) from exc


class AssembleAuthoritativeTraceV2:
    """Assemble the structural trace-v2 projection for one root task.

    Delegates the whole read, validate and reread sequence to the existing
    assembler, then projects. Holds no per-request state.
    """

    def __init__(self, assembler: AssembleAuthoritativeTrace) -> None:
        if assembler is None:
            raise ValueError("assembler must not be None")
        self._assembler = assembler

    async def execute(self, root_task_id: str) -> TraceRootProjectionV2 | None:
        """Return the v2 projection, or ``None`` for an unknown task.

        Raises what the assembler raises (``ValueError`` for an empty ID,
        ``TraceNotRootError``, ``CorruptAuthoritativeRecordError``) and
        ``CorruptAuthoritativeRecordError`` for any v2-only inconsistency.
        """
        evidence = await self._assembler.execute_v2_evidence(root_task_id)
        if evidence is None:
            return None
        return project_trace_v2(evidence)
