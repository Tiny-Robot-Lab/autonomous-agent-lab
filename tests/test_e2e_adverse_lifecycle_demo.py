"""Deterministic end-to-end adverse lifecycle validation tests for Issue #250 Increment 3A.

Governed by ADR-0006, ADR-0007, ADR-0011, and Issue #250:
- Scenario 1: PARTIAL 2/3 barrier satisfaction with authoritative residual closure;
- Scenario 2: Canonical Analysis child failure under WAIT_ALL with observable progression;
- Scenario 3: Acknowledged execution claim expiry -> recovery_required -> authorized
  restore_claimable recovery -> reclaim under new epoch -> completion;
- Scenario 4: Frozen wave deadline timeout -> residual closure -> parent resumption;
- Strictly preserves Issue #35 boundary: no child-result aggregation, no ranking,
  no synthesis, no contributor attribution.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from agent_contracts import CompletionCommand
from agent_infrastructure import OrchestratorClient
from analysis_agent.domain.analysis import AnalysisReport, analyze_material
from analysis_agent.main import run_analysis_agent
from orchestrator.config import Settings
from orchestrator.domain.principal import compute_token_digest
from orchestrator.presentation.api import create_app
from research_agent.main import run_research_agent

from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

PEPPER = "test_e2e_adverse_pepper_12345678901234567890"
PROOF_PEPPER = "test_e2e_adverse_proof_pepper_098765432109876543210987654321"
RESEARCH_1_TOKEN = "secret-token-adverse-research-1"
RESEARCH_2_TOKEN = "secret-token-adverse-research-2"
ANALYSIS_1_TOKEN = "secret-token-adverse-analysis-1"
RECOVERY_OPERATOR_TOKEN = "secret-token-adverse-recovery-op"

PRINCIPALS_CONFIG: dict[str, dict[str, Any]] = {
    "principal-research-1": {
        "principal_id": "principal-research-1",
        "bound_agent_id": "research-agent-1",
        "authorized_capabilities": ["research"],
        "token_digest": compute_token_digest(RESEARCH_1_TOKEN, PEPPER),
        "active": True,
    },
    "principal-research-2": {
        "principal_id": "principal-research-2",
        "bound_agent_id": "research-agent-2",
        "authorized_capabilities": ["research"],
        "token_digest": compute_token_digest(RESEARCH_2_TOKEN, PEPPER),
        "active": True,
    },
    "principal-analysis-1": {
        "principal_id": "principal-analysis-1",
        "bound_agent_id": "analysis-agent-1",
        "authorized_capabilities": ["analysis"],
        "token_digest": compute_token_digest(ANALYSIS_1_TOKEN, PEPPER),
        "active": True,
    },
    "principal-recovery-op": {
        "principal_id": "principal-recovery-op",
        "bound_agent_id": "recovery-op",
        "authorized_capabilities": ["recovery_operator"],
        "token_digest": compute_token_digest(RECOVERY_OPERATOR_TOKEN, PEPPER),
        "active": True,
    },
}


class MockEventBus:
    def __init__(self, signals: list[Any] | None = None) -> None:
        self.published: list[Any] = []
        self.current_state: str = "idle"
        self._signals = list(signals or [])

    async def publish(self, event: Any) -> None:
        self.published.append(event)
        if hasattr(event, "state"):
            self.current_state = event.state

    async def register(self, metadata: Any) -> None:
        pass

    async def heartbeat(self, heartbeat: Any) -> None:
        pass

    async def next_signal(self) -> Any:
        if self._signals:
            return self._signals.pop(0)
        await asyncio.sleep(0.01)
        raise TimeoutError("No more signals in mock event bus")

    async def aclose(self) -> None:
        pass


class DeterministicFailingAnalyzer:
    """Dependency-injected analyzer that fails deterministically on a specific invocation index."""

    def __init__(self, fail_call_index: int = 2) -> None:
        self.call_count = 0
        self.fail_call_index = fail_call_index

    def analyze(self, material: str) -> AnalysisReport:
        self.call_count += 1
        if self.call_count == self.fail_call_index:
            raise RuntimeError(
                f"Injected analysis execution failure for adverse lifecycle validation (call {self.call_count})"
            )
        return analyze_material(material)


def _build_test_app(store: InMemoryAuthoritativeTaskStore) -> tuple[Any, Settings]:
    settings = Settings(
        redis_url="redis://fake:6379/15",
        app_env="test",
        task_delivery_mode="authenticated_claim",
        claim_delivery_lease_seconds=30.0,
        child_claim_deadline_seconds=120.0,
        runtime_credential_pepper=PEPPER,
        assignment_proof_pepper=PROOF_PEPPER,
        runtime_principals=PRINCIPALS_CONFIG,
    )
    app = create_app(
        settings=settings,
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        result_reader=store,
    )
    return app, settings


@pytest.mark.anyio
async def test_e2e_partial_barrier_satisfaction_and_residual_closure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 1: PARTIAL 2/3 barrier reaches satisfaction with residual child closure."""
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _build_test_app(store)
    transport = httpx.ASGITransport(app=app)
    demo_prompt = "Propose a deployment plan for a partial-barrier collaborative wave."

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        # 1. Register root parent task
        resp = await http_client.post(
            "/api/tasks",
            json={"prompt": demo_prompt, "capability": "research"},
        )
        assert resp.status_code == 202
        parent_id = resp.json()["task_id"]

        # 2. Research agent executes initial turn with RESEARCH_DELEGATION_MODE="delegate_analysis_wave_partial"
        initial_hint = store.hints[0]
        monkeypatch.setenv("AGENT_ID", "research-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_1_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave_partial")
        monkeypatch.setenv("RESEARCH_EXECUTOR", "stub")
        monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
        monkeypatch.delenv("REDIS_URL", raising=False)
        monkeypatch.delenv("REDIS_USERNAME", raising=False)
        monkeypatch.delenv("REDIS_PASSWORD_FILE", raising=False)

        bus_1 = MockEventBus([initial_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_1),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        # Verify parent waiting_for_children and PARTIAL wave accepted
        assert store.statuses[parent_id] == "waiting_for_children"
        analysis_hints = [
            h for h in store.hints if h.capability == "analysis" and h.execution_kind == "delegated_child"
        ]
        assert len(analysis_hints) == 3
        child_ids = [h.task_id for h in analysis_hints]

        collab_wave = await http_client.get(f"/api/tasks/{parent_id}/collaboration")
        assert collab_wave.status_code == 200
        data_wave = collab_wave.json()
        assert data_wave["parent_status"] == "waiting_for_children"
        assert data_wave["has_collaboration"] is True
        assert data_wave["barrier_policy"] == "PARTIAL"
        assert data_wave["wave_resolution"] is None
        assert len(data_wave["children"]) == 3
        for ch in data_wave["children"]:
            assert ch["status"] == "pending"

        # 3. Deterministic execution order: Execute Child 1 to completion
        monkeypatch.setenv("AGENT_ID", "analysis-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", ANALYSIS_1_TOKEN)

        bus_child_1 = MockEventBus([analysis_hints[0]])
        with (
            patch("analysis_agent.main.RedisBus", return_value=bus_child_1),
            patch(
                "analysis_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_analysis_agent(max_signals=1)

        assert store.statuses[child_ids[0]] == "completed"
        # Wave must remain unresolved after 1 of 3 (needs ceil(3 * 2/3) = 2)
        assert store.statuses[parent_id] == "waiting_for_children"
        collab_after_1 = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_after_1["wave_resolution"] is None
        assert collab_after_1["children"][0]["status"] == "completed"
        assert collab_after_1["children"][1]["status"] == "pending"
        assert collab_after_1["children"][2]["status"] == "pending"

        # 4. Execute Child 2 to completion -> reaches threshold (2/3)
        bus_child_2 = MockEventBus([analysis_hints[1]])
        with (
            patch("analysis_agent.main.RedisBus", return_value=bus_child_2),
            patch(
                "analysis_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_analysis_agent(max_signals=1)

        assert store.statuses[child_ids[1]] == "completed"

        # 5. Assert authoritative barrier resolution SATISFIED and residual closure of Child 3
        assert store.statuses[parent_id] == "resumable"
        assert store.statuses[child_ids[2]] == "ended / barrier_resolved"

        # Collaboration projection verification
        collab_after_2 = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_after_2["parent_status"] == "resumable"
        assert collab_after_2["continuation_state"] == "released"
        assert collab_after_2["barrier_policy"] == "PARTIAL"
        assert collab_after_2["wave_resolution"] == "SATISFIED"
        assert collab_after_2["children"][0]["status"] == "completed"
        assert collab_after_2["children"][0]["terminal_status"] == "completed"
        assert collab_after_2["children"][1]["status"] == "completed"
        assert collab_after_2["children"][1]["terminal_status"] == "completed"
        assert collab_after_2["children"][2]["status"] == "ended / barrier_resolved"
        assert collab_after_2["children"][2]["terminal_status"] is None

        # 6. Assert Child 3 cannot later claim or complete
        claim_resp = await http_client.post(
            "/api/tasks/claim",
            headers={"Authorization": f"Bearer {ANALYSIS_1_TOKEN}"},
            json={
                "task_id": child_ids[2],
                "request_id": f"req-late-{uuid4().hex[:8]}",
                "capability": "analysis",
                "execution_kind": "delegated_child",
            },
        )
        assert claim_resp.status_code in (404, 409)

        # 7. Resumed Research turn runs under epoch 2 and completes lifecycle-only
        resumption_hints = [
            h for h in store.hints
            if h.capability == "research" and h.execution_kind == "resumed_continuation"
        ]
        assert len(resumption_hints) == 1
        resumed_hint = resumption_hints[0]
        assert resumed_hint.expected_continuation_version == 2

        monkeypatch.setenv("AGENT_ID", "research-agent-2")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_2_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "complete_locally")

        bus_resumed = MockEventBus([resumed_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_resumed),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        # 8. Verify parent completion
        assert store.statuses[parent_id] == "completed"
        assert (await store.get_fencing_epoch(parent_id)) == 2

        parent_result = await store.get_canonical_result(parent_id)
        assert parent_result is not None
        assert "Primary Research Evidence:" in parent_result.output
        assert "Collaboration Outcome:" in parent_result.output
        assert (
            "Authoritative wave resolution: SATISFIED across 3 analysis children (barrier_policy=PARTIAL"
            in parent_result.output
        )
        assert "Structured child-result aggregation remains Issue #35" not in parent_result.output
        assert "required_success=2/3" in parent_result.output
        assert "successful_contributions=2" in parent_result.output
        assert "Closed at barrier resolution without contribution." in parent_result.output

        collab_final = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_final["parent_status"] == "completed"
        assert collab_final["wave_resolution"] == "SATISFIED"
        assert collab_final["children"][2]["status"] == "ended / barrier_resolved"


@pytest.mark.anyio
async def test_e2e_analysis_child_canonical_failure_wait_all(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 2: Canonical child failure under WAIT_ALL proves mixed terminal progression."""
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _build_test_app(store)
    transport = httpx.ASGITransport(app=app)
    demo_prompt = "Propose a deployment plan with canonical child failure under WAIT_ALL."

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        # 1. Register root parent task
        resp = await http_client.post(
            "/api/tasks",
            json={"prompt": demo_prompt, "capability": "research"},
        )
        assert resp.status_code == 202
        parent_id = resp.json()["task_id"]

        # 2. Research agent executes initial turn with WAIT_ALL wave
        initial_hint = store.hints[0]
        monkeypatch.setenv("AGENT_ID", "research-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_1_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave")
        monkeypatch.setenv("RESEARCH_EXECUTOR", "stub")
        monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
        monkeypatch.delenv("REDIS_URL", raising=False)
        monkeypatch.delenv("REDIS_USERNAME", raising=False)
        monkeypatch.delenv("REDIS_PASSWORD_FILE", raising=False)

        bus_1 = MockEventBus([initial_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_1),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        analysis_hints = [
            h for h in store.hints if h.capability == "analysis" and h.execution_kind == "delegated_child"
        ]
        assert len(analysis_hints) == 3
        child_ids = [h.task_id for h in analysis_hints]

        # 3. Inject deterministic failing analyzer: fails on call 2 (Child 2)
        failing_analyzer = DeterministicFailingAnalyzer(fail_call_index=2)
        monkeypatch.setenv("AGENT_ID", "analysis-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", ANALYSIS_1_TOKEN)

        bus_analysis = MockEventBus(list(analysis_hints))
        with (
            patch("analysis_agent.main.RedisBus", return_value=bus_analysis),
            patch(
                "analysis_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
            patch(
                "analysis_agent.main.DeterministicMaterialAnalyzer",
                return_value=failing_analyzer,
            ),
        ):
            await run_analysis_agent(max_signals=3)

        # 4. Verify canonical outcomes: Child 1 completed, Child 2 failed, Child 3 completed
        assert store.statuses[child_ids[0]] == "completed"
        outcome_1 = await store.get_terminal_outcome(child_ids[0])
        assert outcome_1 is not None and outcome_1.terminal_status == "completed"

        assert store.statuses[child_ids[1]] == "failed"
        outcome_2 = await store.get_terminal_outcome(child_ids[1])
        assert outcome_2 is not None and outcome_2.terminal_status == "failed"
        assert outcome_2.failure_code == "EXECUTION_FAILED"
        # Zero secret or raw exception leakage
        assert "password" not in str(outcome_2.to_dict()).lower()

        assert store.statuses[child_ids[2]] == "completed"
        outcome_3 = await store.get_terminal_outcome(child_ids[2])
        assert outcome_3 is not None and outcome_3.terminal_status == "completed"

        # 5. WAIT_ALL requires all required children terminal (not all success).
        # Therefore: 2 completed + 1 failed -> all terminal -> wave SATISFIED -> parent resumable.
        assert store.statuses[parent_id] == "resumable"

        collab = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab["parent_status"] == "resumable"
        assert collab["barrier_policy"] == "WAIT_ALL"
        assert collab["wave_resolution"] == "SATISFIED"
        assert collab["children"][0]["status"] == "completed"
        assert collab["children"][0]["terminal_status"] == "completed"
        assert collab["children"][1]["status"] == "failed"
        assert collab["children"][1]["terminal_status"] == "failed"
        assert collab["children"][2]["status"] == "completed"
        assert collab["children"][2]["terminal_status"] == "completed"

        # 6. Resumed Research executes and completes lifecycle-only
        resumption_hints = [
            h for h in store.hints
            if h.capability == "research" and h.execution_kind == "resumed_continuation"
        ]
        assert len(resumption_hints) == 1
        resumed_hint = resumption_hints[0]

        monkeypatch.setenv("AGENT_ID", "research-agent-2")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_2_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "complete_locally")

        bus_resumed = MockEventBus([resumed_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_resumed),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        assert store.statuses[parent_id] == "completed"
        parent_result = await store.get_canonical_result(parent_id)
        assert parent_result is not None
        assert "Primary Research Evidence:" in parent_result.output
        assert "Collaboration Outcome:" in parent_result.output
        assert (
            "Authoritative wave resolution: SATISFIED across 3 analysis children"
            in parent_result.output
        )
        assert "Structured child-result aggregation remains Issue #35" not in parent_result.output
        assert "successful_contributions=2" in parent_result.output
        assert "status=failed" in parent_result.output


@pytest.mark.anyio
async def test_e2e_analysis_child_expiry_recovery_reclaim_and_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 3: Execution expiry -> recovery_required -> restore_claimable -> reclaim -> completion."""
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _build_test_app(store)
    transport = httpx.ASGITransport(app=app)
    demo_prompt = "Propose a deployment plan with child execution expiry and authorized recovery."

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        # 1. Register root parent task
        resp = await http_client.post(
            "/api/tasks",
            json={"prompt": demo_prompt, "capability": "research"},
        )
        assert resp.status_code == 202
        parent_id = resp.json()["task_id"]

        # 2. Research initial wave delegation
        initial_hint = store.hints[0]
        monkeypatch.setenv("AGENT_ID", "research-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_1_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave")
        monkeypatch.setenv("RESEARCH_EXECUTOR", "stub")
        monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
        monkeypatch.delenv("REDIS_URL", raising=False)
        monkeypatch.delenv("REDIS_USERNAME", raising=False)
        monkeypatch.delenv("REDIS_PASSWORD_FILE", raising=False)

        bus_1 = MockEventBus([initial_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_1),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        analysis_hints = [
            h for h in store.hints if h.capability == "analysis" and h.execution_kind == "delegated_child"
        ]
        assert len(analysis_hints) == 3
        target_child_id = analysis_hints[0].task_id

        # 3. Analysis claims and acknowledges Child 1 (enters working state with epoch 1)
        client = OrchestratorClient("http://test", ANALYSIS_1_TOKEN, transport=transport)
        assignment, proof = await client.claim_task(
            task_id=target_child_id,
            request_id=f"req-exp-{uuid4().hex[:8]}",
            capability="analysis",
            execution_kind="delegated_child",
        )
        await client.acknowledge_assignment(target_child_id, assignment["assignment_id"], proof)

        active_claim = await store.get_active_claim(target_child_id)
        assert active_claim is not None
        assert active_claim.state == "acknowledged"
        assert active_claim.fencing_epoch == 1
        assert active_claim.execution_expires_at is not None

        # Assert collaboration projection shows Working
        collab_working = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_working["children"][0]["status"] == "working"

        # 4. Invoke evaluate-expiry with explicit now > execution_expires_at via recovery_operator
        expires_at_dt = datetime.fromisoformat(active_claim.execution_expires_at)
        expired_now = (expires_at_dt + timedelta(seconds=5)).isoformat()

        eval_resp = await http_client.post(
            f"/api/tasks/{target_child_id}/evaluate-expiry",
            headers={"Authorization": f"Bearer {RECOVERY_OPERATOR_TOKEN}"},
            json={"now": expired_now},
        )
        assert eval_resp.status_code == 200
        assert eval_resp.json()["action"] == "recovery_required"
        assert eval_resp.json()["status"] == "recovery_required"

        # Assert child transitioned to recovery_required
        assert store.statuses[target_child_id] == "recovery_required"
        collab_rec_req = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_rec_req["children"][0]["status"] == "recovery_required"

        # 5. Assert stale assignment/fence can no longer complete
        stale_command = CompletionCommand(
            completion_command_id=f"cmd-stale-{uuid4().hex[:8]}",
            assignment_id=assignment["assignment_id"],
            execution_kind="delegated_child",
            failure_code="EXECUTION_FAILED",
        )
        stale_resp = await http_client.post(
            f"/api/tasks/{target_child_id}/completion",
            headers={
                "Authorization": f"Bearer {ANALYSIS_1_TOKEN}",
                "X-Assignment-Proof": proof,
            },
            json=stale_command.to_dict(),
        )
        assert stale_resp.status_code in (403, 404, 409)

        # 6. Invoke resolve-expired-claim with disposition=restore_claimable via recovery_operator
        expiry_record = await store.get_claim_expiry(target_child_id)
        assert expiry_record is not None

        rec_resp = await http_client.post(
            f"/api/tasks/{target_child_id}/resolve-expired-claim",
            headers={"Authorization": f"Bearer {RECOVERY_OPERATOR_TOKEN}"},
            json={
                "recovery_decision_id": f"rec-dec-{uuid4().hex[:8]}",
                "expired_claim_id": expiry_record.claim_id,
                "expired_assignment_id": expiry_record.assignment_id,
                "expired_fencing_epoch": expiry_record.expired_fencing_epoch,
                "disposition": "restore_claimable",
            },
        )
        assert rec_resp.status_code == 200
        assert rec_resp.json()["restored_status"] == "pending"

        # Assert child returns to pending in store and collaboration projection
        assert store.statuses[target_child_id] == "pending"
        collab_pending = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_pending["children"][0]["status"] == "pending"

        # 7. Normal Analysis runtime reclaims Child 1 under epoch 2 and completes all 3 children
        monkeypatch.setenv("AGENT_ID", "analysis-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", ANALYSIS_1_TOKEN)

        bus_analysis = MockEventBus(list(analysis_hints))
        with (
            patch("analysis_agent.main.RedisBus", return_value=bus_analysis),
            patch(
                "analysis_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_analysis_agent(max_signals=3)

        # Child 1 re-claimed under next epoch (epoch 2) and completed
        assert store.statuses[target_child_id] == "completed"
        assert (await store.get_fencing_epoch(target_child_id)) == 2
        for h in analysis_hints:
            assert store.statuses[h.task_id] == "completed"

        # 8. Wave barrier progresses to SATISFIED and parent resumes
        assert store.statuses[parent_id] == "resumable"
        collab_sat = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_sat["wave_resolution"] == "SATISFIED"

        resumption_hints = [
            h for h in store.hints
            if h.capability == "research" and h.execution_kind == "resumed_continuation"
        ]
        assert len(resumption_hints) == 1

        monkeypatch.setenv("AGENT_ID", "research-agent-2")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_2_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "complete_locally")

        bus_resumed = MockEventBus([resumption_hints[0]])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_resumed),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        assert store.statuses[parent_id] == "completed"
        collab_final = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_final["parent_status"] == "completed"
        assert collab_final["wave_resolution"] == "SATISFIED"


@pytest.mark.anyio
async def test_e2e_wave_timeout_and_parent_resumption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 4: Frozen wave deadline timeout -> residual closure -> parent resumption."""
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _build_test_app(store)
    transport = httpx.ASGITransport(app=app)
    demo_prompt = "Propose a deployment plan with wave deadline timeout and residual closure."

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        # 1. Register root parent task
        resp = await http_client.post(
            "/api/tasks",
            json={"prompt": demo_prompt, "capability": "research"},
        )
        assert resp.status_code == 202
        parent_id = resp.json()["task_id"]

        # 2. Research initial wave delegation
        initial_hint = store.hints[0]
        monkeypatch.setenv("AGENT_ID", "research-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_1_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave")
        monkeypatch.setenv("RESEARCH_EXECUTOR", "stub")
        monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
        monkeypatch.delenv("REDIS_URL", raising=False)
        monkeypatch.delenv("REDIS_USERNAME", raising=False)
        monkeypatch.delenv("REDIS_PASSWORD_FILE", raising=False)

        bus_1 = MockEventBus([initial_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_1),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        analysis_hints = [
            h for h in store.hints if h.capability == "analysis" and h.execution_kind == "delegated_child"
        ]
        assert len(analysis_hints) == 3
        child_ids = [h.task_id for h in analysis_hints]

        collab_init = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        wave_id = collab_init["wave_id"]
        assert wave_id is not None

        accepted_wave = await store.get_accepted_delegation_wave(parent_id, wave_id)
        assert accepted_wave is not None
        deadline_dt = datetime.fromisoformat(accepted_wave.wave_deadline)
        timeout_now = (deadline_dt + timedelta(seconds=10)).isoformat()

        # 3. Execute Child 1 only to completion; Children 2 and 3 remain unresolved
        monkeypatch.setenv("AGENT_ID", "analysis-agent-1")
        monkeypatch.setenv("RUNTIME_TOKEN", ANALYSIS_1_TOKEN)

        bus_child_1 = MockEventBus([analysis_hints[0]])
        with (
            patch("analysis_agent.main.RedisBus", return_value=bus_child_1),
            patch(
                "analysis_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_analysis_agent(max_signals=1)

        assert store.statuses[child_ids[0]] == "completed"
        assert store.statuses[child_ids[1]] == "pending"
        assert store.statuses[child_ids[2]] == "pending"

        # 4. Invoke evaluate-wave-timeout as recovery_operator with now > wave_deadline
        timeout_resp = await http_client.post(
            f"/api/tasks/{parent_id}/waves/{wave_id}/evaluate-timeout",
            headers={"Authorization": f"Bearer {RECOVERY_OPERATOR_TOKEN}"},
            json={"now": timeout_now},
        )
        assert timeout_resp.status_code == 200
        assert timeout_resp.json()["resolved_wave"]["resolution"] == "TIMED_OUT"

        # 5. Assert wave TIMED_OUT, residuals closed, parent resumable
        assert store.statuses[parent_id] == "resumable"
        assert store.statuses[child_ids[0]] == "completed"
        assert store.statuses[child_ids[1]] == "ended / barrier_resolved"
        assert store.statuses[child_ids[2]] == "ended / barrier_resolved"

        # Assert collaboration projection reflects TIMED_OUT and residual closure
        collab_timeout = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_timeout["parent_status"] == "resumable"
        assert collab_timeout["barrier_policy"] == "WAIT_ALL"
        assert collab_timeout["wave_resolution"] == "TIMED_OUT"
        assert collab_timeout["children"][0]["status"] == "completed"
        assert collab_timeout["children"][1]["status"] == "ended / barrier_resolved"
        assert collab_timeout["children"][2]["status"] == "ended / barrier_resolved"

        # 6. Assert residual children cannot later be claimed
        claim_resp = await http_client.post(
            "/api/tasks/claim",
            headers={"Authorization": f"Bearer {ANALYSIS_1_TOKEN}"},
            json={
                "task_id": child_ids[1],
                "request_id": f"req-residual-{uuid4().hex[:8]}",
                "capability": "analysis",
                "execution_kind": "delegated_child",
            },
        )
        assert claim_resp.status_code in (404, 409)

        # 7. Resumed Research executes and completes parent with TIMED_OUT wave context
        resumption_hints = [
            h for h in store.hints
            if h.capability == "research" and h.execution_kind == "resumed_continuation"
        ]
        assert len(resumption_hints) == 1
        resumed_hint = resumption_hints[0]
        assert resumed_hint.expected_continuation_version == 2

        monkeypatch.setenv("AGENT_ID", "research-agent-2")
        monkeypatch.setenv("RUNTIME_TOKEN", RESEARCH_2_TOKEN)
        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "complete_locally")

        bus_resumed = MockEventBus([resumed_hint])
        with (
            patch("research_agent.main.RedisBus", return_value=bus_resumed),
            patch(
                "research_agent.main.OrchestratorClient",
                side_effect=lambda url, token, **kw: OrchestratorClient(url, token, transport=transport, **kw),
            ),
        ):
            await run_research_agent(max_signals=1)

        assert store.statuses[parent_id] == "completed"
        parent_result = await store.get_canonical_result(parent_id)
        assert parent_result is not None
        assert "Primary Research Evidence:" in parent_result.output
        assert "Collaboration Outcome:" in parent_result.output
        assert (
            "Authoritative wave resolution: TIMED_OUT across 3 analysis children"
            in parent_result.output
        )
        assert "Structured child-result aggregation remains Issue #35" not in parent_result.output
        assert "successful_contributions=1" in parent_result.output
        assert "status=completed" in parent_result.output
        assert "Closed at barrier resolution without contribution." in parent_result.output

        collab_final = (await http_client.get(f"/api/tasks/{parent_id}/collaboration")).json()
        assert collab_final["parent_status"] == "completed"
        assert collab_final["wave_resolution"] == "TIMED_OUT"
