import json
from datetime import datetime
from typing import Any

from agent_contracts import (
    AgentCandidate,
    LivenessPolicy,
    TaskContinuationV2,
    WaveResolution,
    evaluate_agent_record,
)
from agent_contracts.capabilities import DISALLOWED_METADATA_KEYS

from orchestrator.application.contribution_projection import (
    build_child_state_snapshot,
    project_contributions,
)
from orchestrator.domain.capability import AgentCapability
from orchestrator.domain.task import CorruptAuthoritativeRecordError

from .ports import (
    AuthoritativeTaskStore,
    CollaborationSnapshot,
    CollaborationSnapshotReader,
    ResultReader,
    ResultSnapshotReader,
    StateReader,
    TurnCompletionStore,
)


class GetAgentStates:
    def __init__(self, reader: StateReader) -> None:
        self._reader = reader

    async def execute(self) -> list[dict[str, Any]]:
        return await self._reader.agents()


class GetRecentEvents:
    def __init__(self, reader: StateReader) -> None:
        self._reader = reader

    async def execute(self, limit: int = 50) -> list[dict[str, str]]:
        bounded_limit = min(max(limit, 1), 100)
        return await self._reader.events(limit=bounded_limit)


class GetTaskResult:
    """Query a task's result.

    ``reader`` evaluates expiry, and may record it, across several separate
    reads. With ``snapshots`` the answer then comes from one consistent read
    instead (Issue #326). The two steps are not atomic together: a deadline
    that passes between them shows up on the next query.
    """

    def __init__(
        self, reader: ResultReader, snapshots: ResultSnapshotReader | None = None
    ) -> None:
        self._reader = reader
        self._snapshots = snapshots

    async def execute(self, task_id: str, now: str = "") -> dict[str, Any] | None:
        evaluated = await self._reader.get_result(task_id, now=now)
        if self._snapshots is None:
            return evaluated
        return await self._snapshots.read_result_snapshot(task_id)


class GetRoutingDecision:
    """Query a recorded routing decision by its associated task ID."""

    def __init__(self, reader: StateReader) -> None:
        self._reader = reader

    async def execute(self, task_id: str) -> dict[str, Any] | None:
        if not task_id or not str(task_id).strip():
            raise ValueError("task_id must not be empty")
        return await self._reader.routing_decision(str(task_id).strip())


class GetTaskInferenceTelemetry:
    """Query task-scoped inference execution telemetry and fallback history."""

    def __init__(self, reader: StateReader) -> None:
        self._reader = reader

    async def execute(self, task_id: str) -> dict[str, Any] | None:
        if not task_id or not str(task_id).strip():
            raise ValueError("task_id must not be empty")
        return await self._reader.task_inference_telemetry(str(task_id).strip())


class GetTaskChildren:
    """Query immediate child task IDs for an authoritative parent task."""

    def __init__(self, task_store: AuthoritativeTaskStore) -> None:
        self._task_store = task_store

    async def execute(self, parent_task_id: str) -> list[str] | None:
        if not parent_task_id or not str(parent_task_id).strip():
            raise ValueError("task_id must not be empty")
        clean_id = str(parent_task_id).strip()

        lineage = await self._task_store.get_lineage(clean_id)
        if lineage is None:
            return None

        return await self._task_store.get_children(clean_id)


class FindCandidatesByCapability:
    """Query registered agents providing a required capability and eligible for task dispatch."""

    def __init__(
        self,
        reader: StateReader,
        policy: LivenessPolicy | None = None,
    ) -> None:
        self._reader = reader
        self._policy = policy or LivenessPolicy()

    async def execute(
        self,
        capability: AgentCapability | str,
        as_of: datetime | str | None = None,
    ) -> list[AgentCandidate]:
        if isinstance(capability, AgentCapability):
            target_cap = capability.value.lower()
        elif isinstance(capability, str):
            target_cap = capability.strip().lower()
            if not target_cap:
                raise ValueError("capability must not be empty")
        else:
            raise TypeError(
                f"capability must be an AgentCapability or str, got {type(capability).__name__}"
            )

        raw_agents = await self._reader.agents()
        candidates: list[AgentCandidate] = []

        for entry in raw_agents:
            if not isinstance(entry, dict):
                continue

            raw_agent_id = entry.get("agent_id")
            if not raw_agent_id or not str(raw_agent_id).strip():
                continue

            raw_capabilities = entry.get("capabilities", [])
            if isinstance(raw_capabilities, str):
                try:
                    raw_capabilities = json.loads(raw_capabilities)
                except (json.JSONDecodeError, TypeError):
                    raw_capabilities = [raw_capabilities]

            if not isinstance(raw_capabilities, list):
                continue

            normalized_capabilities: list[str] = [
                str(c).strip().lower()
                for c in raw_capabilities
                if isinstance(c, (str, AgentCapability)) and str(c).strip()
            ]

            # Step 1: Capability match check
            if target_cap not in normalized_capabilities:
                continue

            # Step 2: Availability evaluation using runtime liveness policy
            availability = evaluate_agent_record(
                entry,
                as_of=as_of,
                policy=self._policy,
            )

            # Step 3: Eligibility check (only READY agents with fresh heartbeats are eligible)
            if not availability.is_eligible:
                continue

            # Step 4: Extract and sanitize provider metadata
            raw_providers = entry.get("providers", {})
            if isinstance(raw_providers, str):
                try:
                    raw_providers = json.loads(raw_providers)
                except (json.JSONDecodeError, TypeError):
                    raw_providers = {}

            sanitized_providers: dict[str, str] = {}
            if isinstance(raw_providers, dict):
                for k, v in raw_providers.items():
                    k_str = str(k).strip()
                    k_lower = k_str.lower()
                    if any(disallowed in k_lower for disallowed in DISALLOWED_METADATA_KEYS):
                        continue
                    sanitized_providers[k_str] = str(v)

            raw_dispatch_target = entry.get("dispatch_target")

            candidates.append(
                AgentCandidate(
                    agent_id=str(raw_agent_id).strip(),
                    capabilities=normalized_capabilities,
                    agent_type=str(entry.get("agent_type", "agent")),
                    execution_state=availability.execution_state,
                    availability=availability,
                    providers=sanitized_providers,
                    dispatch_target=(
                        str(raw_dispatch_target).strip()
                        if raw_dispatch_target
                        else None
                    ),
                )
            )

        return candidates


QueryAgentsByCapability = FindCandidatesByCapability


class GetTaskCollaboration:
    """Query authoritative collaboration lifecycle state for a parent task.

    Without ``snapshots`` the stores are read one record at a time, and those
    reads evaluate expiry as they go. With it, expiry is evaluated first and the
    answer then comes from one consistent read instead (Issue #326). The two
    steps are not atomic together: a deadline that passes between them shows up
    on the next query.
    """

    def __init__(
        self,
        task_store: AuthoritativeTaskStore,
        completion_store: TurnCompletionStore | None = None,
        snapshots: CollaborationSnapshotReader | None = None,
    ) -> None:
        self._task_store = task_store
        self._completion_store = (
            completion_store
            if completion_store is not None
            else (task_store if isinstance(task_store, TurnCompletionStore) else None)
        )
        self._snapshots = snapshots

    async def execute(self, parent_task_id: str) -> dict[str, Any] | None:
        if not parent_task_id or not str(parent_task_id).strip():
            raise ValueError("task_id must not be empty")
        clean_id = str(parent_task_id).strip()

        try:
            if self._snapshots is None:
                return await self._respond(clean_id, self._task_store, self._completion_store)
            await self._evaluate_expiry(clean_id)
            snapshot = await self._snapshots.read_collaboration_snapshot(clean_id)
            return await self._respond(clean_id, snapshot, snapshot)
        except UnicodeDecodeError as exc:
            # A ValueError, which callers would take for a bad request. Only a
            # stored record can cause it: the task ID is already text.
            raise CorruptAuthoritativeRecordError(
                "A record consulted for the collaboration response is not valid UTF-8"
            ) from exc

    async def _evaluate_expiry(self, clean_id: str) -> None:
        """Evaluate expiry for the parent, then for each child of its wave.

        Reading a status is what evaluates, and may record, that task's expiry.
        This follows the read order of :meth:`_respond` and stops where that
        would stop, so a damaged task triggers no further expiry. Reporting the
        damage is left to the snapshot.
        """
        if await self._task_store.get_status(clean_id) is None:
            return
        version = await self._task_store.get_latest_continuation_version(clean_id)
        if version is None or version < 2:
            return
        continuation = await self._task_store.get_continuation(
            clean_id, continuation_version=version
        )
        if not isinstance(continuation, TaskContinuationV2):
            return
        wave_id = continuation.wave_id
        accepted = await self._task_store.get_accepted_delegation_wave(clean_id, wave_id)
        if accepted is None:
            return
        resolved = await self._task_store.get_resolved_delegation_wave(clean_id, wave_id)
        if resolved is not None and not (
            accepted.required_child_task_ids
            == continuation.required_child_task_ids
            == resolved.required_child_task_ids
        ):
            return
        reads_results = (
            resolved is not None and resolved.resolution != WaveResolution.CANCELLED.value
        )
        for child_id in accepted.required_child_task_ids:
            if await self._task_store.get_status(child_id) is None:
                return
            if self._completion_store is not None:
                # Read only because a corrupt record stops the response here.
                await self._completion_store.get_terminal_outcome(child_id)
                if reads_results:
                    await self._completion_store.get_canonical_result(child_id)

    async def _respond(
        self,
        clean_id: str,
        task_store: AuthoritativeTaskStore | CollaborationSnapshot,
        completion_store: TurnCompletionStore | CollaborationSnapshot | None,
    ) -> dict[str, Any] | None:
        """Build the response from the given stores alone."""
        # 1. Authoritative parent status and existence
        parent_status = await task_store.get_status(clean_id)
        if parent_status is None:
            # Check if parent task exists via lineage or input
            lineage = await task_store.get_lineage(clean_id)
            if lineage is not None:
                raise CorruptAuthoritativeRecordError(
                    f"Parent task '{clean_id}' exists in lineage but status record is missing"
                )
            parent_input = await task_store.get_task_input(clean_id, 1)
            if parent_input is not None:
                raise CorruptAuthoritativeRecordError(
                    f"Parent task '{clean_id}' exists in task input but status record is missing"
                )
            return None

        # 2. Check continuation version and record
        latest_ver = await task_store.get_latest_continuation_version(clean_id)
        if latest_ver is None or latest_ver < 2:
            return {
                "parent_task_id": clean_id,
                "parent_status": parent_status,
                "has_collaboration": False,
                "continuation_version": None,
                "continuation_state": None,
                "wave_id": None,
                "barrier_policy": None,
                "wave_resolution": None,
                "children": [],
                "contributions": [],
                "required_success": None,
            }

        continuation = await task_store.get_continuation(
            clean_id, continuation_version=latest_ver
        )
        if continuation is None:
            raise CorruptAuthoritativeRecordError(
                f"Continuation version {latest_ver} recorded for task '{clean_id}' but continuation record is missing"
            )

        if not isinstance(continuation, TaskContinuationV2):
            raise CorruptAuthoritativeRecordError(
                f"Continuation version {latest_ver} for task '{clean_id}' is not TaskContinuationV2 (got {type(continuation).__name__})"
            )

        wave_id = continuation.wave_id
        accepted_wave = await task_store.get_accepted_delegation_wave(
            clean_id, wave_id
        )
        if accepted_wave is None:
            raise CorruptAuthoritativeRecordError(
                f"Accepted delegation wave '{wave_id}' missing for collaborative task '{clean_id}'"
            )

        resolved_wave = await task_store.get_resolved_delegation_wave(
            clean_id, wave_id
        )
        wave_resolution = (
            resolved_wave.resolution
            if resolved_wave is not None
            else continuation.wave_resolution
        )

        # Issue #37 correction: three-way membership consistency across the
        # canonical records the public projection reads. The wave contracts
        # normalize membership to sorted tuples, so exact tuple equality
        # applies. Any divergence is corrupt authoritative state: fail closed
        # with no partial lifecycle/contribution response rather than
        # omitting, adding, reordering, or normalizing children to fit.
        if resolved_wave is not None and (
            tuple(accepted_wave.required_child_task_ids)
            != tuple(resolved_wave.required_child_task_ids)
            or tuple(continuation.required_child_task_ids)
            != tuple(resolved_wave.required_child_task_ids)
        ):
            raise CorruptAuthoritativeRecordError(
                f"Delegation wave '{wave_id}' membership is inconsistent "
                f"across canonical records for task '{clean_id}'"
            )

        # Request-local single-read child-state snapshot: every required child's
        # canonical lifecycle status is read exactly once per request, in
        # authoritative membership order. Lifecycle rows and the contribution
        # projection below both consume this exact snapshot, so the response
        # can never pair a lifecycle row with a contribution built from a
        # different observation. Results are included for resolved
        # non-cancelled waves so the projection can prove result
        # presence/absence without re-reading.
        snapshots = await build_child_state_snapshot(
            task_store=task_store,
            completion_store=completion_store,
            required_ids=tuple(accepted_wave.required_child_task_ids),
            include_results=resolved_wave is not None
            and resolved_wave.resolution != WaveResolution.CANCELLED.value,
        )

        children_list: list[dict[str, Any]] = []
        for snapshot in snapshots:
            child_id = snapshot.child_task_id

            child_input = await task_store.get_task_input(
                child_id, input_version=1
            )
            if child_input is None:
                raise CorruptAuthoritativeRecordError(
                    f"Required child '{child_id}' for wave '{wave_id}' missing TaskInput v1"
                )
            intent = child_input.prompt

            terminal_status = None
            if snapshot.outcome is not None:
                terminal_status = snapshot.outcome.terminal_status

            children_list.append({
                "task_id": child_id,
                "intent": intent,
                "status": snapshot.status,
                "terminal_status": terminal_status,
            })

        # Structured specialist contributions (Issue #37): read-only view of
        # the authoritative #35 aggregation for resolved waves only. Missing,
        # corrupt, inconsistent, or unsafe contribution data fails closed via
        # CorruptAuthoritativeRecordError (HTTP 500); unresolved waves stay
        # lifecycle-only with no contribution section.
        # ADR-0012: CANCELLED is terminal with no resumed synthesis path, so a
        # canonically cancelled wave keeps its authoritative lifecycle display
        # with no structured contributions; the absence of contributions is
        # not corruption and nothing is fabricated to fill it.
        contributions: list[dict[str, Any]] = []
        required_success: str | None = None
        if resolved_wave is not None:
            if resolved_wave.resolution == WaveResolution.CANCELLED.value:
                pass
            else:
                contributions, required_success = await project_contributions(
                    task_store=task_store,
                    completion_store=completion_store,
                    parent_task_id=clean_id,
                    resolved_wave=resolved_wave,
                    snapshots=snapshots,
                )

        return {
            "parent_task_id": clean_id,
            "parent_status": parent_status,
            "has_collaboration": True,
            "continuation_version": continuation.continuation_version,
            "continuation_state": continuation.state,
            "wave_id": wave_id,
            "barrier_policy": accepted_wave.barrier_policy,
            "wave_resolution": wave_resolution,
            "children": children_list,
            "contributions": contributions,
            "required_success": required_success,
        }
