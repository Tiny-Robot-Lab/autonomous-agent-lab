"""Deterministic structured synthesis for resumed multi-child Research (Issue #35 Increment 3).

Governed by ADR-0012: the Orchestrator assembles the authoritative
ContributionBundle; Research performs content synthesis. This module is the
deterministic structured synthesis baseline — pure string building over
validated bundle fields. No inference, ranking, confidence, provider
commentary, or runtime/executor identity is added here; model-assisted
synthesis may consume the same bundle in the future but is not required.

The synthesis output is human-readable deterministic text plus structured
source wrappers carried into ``TaskResult.sources``. The fenced parent
completion remains the sole authoritative final commit point.
"""

from __future__ import annotations

from typing import Any

from agent_contracts import ContributionBundle

#: Exact deterministic statement for waves with zero successful contributions.
ZERO_SUCCESS_STATEMENT = "No successful specialist contribution was produced in this wave."

_RESIDUAL_STATUS = "ended / barrier_resolved"


def synthesize_deterministic_aggregation(
    *,
    primary_evidence_text: str,
    bundle: ContributionBundle,
    barrier_policy: str,
    required_success: str | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Build the deterministic parent aggregation for one validated bundle.

    Returns ``(output_text, source_wrappers)``. Every required child appears
    exactly once in immutable required-wave-membership order. Each successful
    child's sources are wrapped as ``{"child_task_id", "capability",
    "source"}`` with the original source dict preserved verbatim and
    duplicates kept. Raises ``ValueError`` for empty primary evidence so a
    degraded input can never produce a plausible placeholder result.
    """
    if not isinstance(primary_evidence_text, str) or not primary_evidence_text.strip():
        raise ValueError("primary_evidence_text must be a non-empty string")
    if not isinstance(bundle, ContributionBundle):
        raise TypeError(f"bundle must be a ContributionBundle, got {type(bundle).__name__}")
    clean_policy = str(barrier_policy).strip()
    if not clean_policy:
        raise ValueError("barrier_policy must be a non-empty string")

    contributions = list(bundle.contributions)
    successful = sum(1 for c in contributions if c.status == "completed")

    header_lines = [
        "Primary Research Evidence:",
        primary_evidence_text.strip(),
        "",
        "Collaboration Outcome:",
        f"Authoritative wave resolution: {bundle.resolution} across "
        f"{len(contributions)} analysis children (barrier_policy={clean_policy}"
        + (
            f", required_success={str(required_success).strip()}"
            if required_success and str(required_success).strip()
            else ""
        )
        + f", successful_contributions={successful}).",
    ]

    child_lines: list[str] = []
    for contrib in contributions:
        outcome_ref = contrib.outcome_id if contrib.outcome_id is not None else "none"
        child_lines.append(
            f"- Child {contrib.child_task_id} (capability={contrib.required_capability}, "
            f"status={contrib.status}, outcome={outcome_ref}):"
        )
        if contrib.status == "completed":
            child_lines.append(f"  {contrib.result_output}")
        elif contrib.status in ("failed", "claim_timed_out"):
            child_lines.append(f"  {contrib.failure_summary}")
        elif contrib.status == "dispatch_failed":
            child_lines.append("  No child result was produced (dispatch_failed).")
        elif contrib.status == _RESIDUAL_STATUS:
            child_lines.append("  Closed at barrier resolution without contribution.")
        else:  # pragma: no cover - contract restricts status values
            raise ValueError(f"Unsupported contribution status: '{contrib.status}'")

    if successful == 0:
        child_lines.append(ZERO_SUCCESS_STATEMENT)

    sources: list[dict[str, Any]] = []
    for contrib in contributions:
        if contrib.status != "completed" or not contrib.sources:
            continue
        for entry in contrib.sources:
            sources.append(
                {
                    "child_task_id": contrib.child_task_id,
                    "capability": contrib.required_capability,
                    "source": dict(entry),
                }
            )

    return "\n".join(header_lines + child_lines), sources
