# ADR 0012: Authoritative Multi-Child Specialist Result Aggregation

Status: Accepted
Date accepted: 2026-11-29
Related issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/35
Extends: ADR-0006, ADR-0007, ADR-0011
Supersedes: N/A

## Review status

Accepted after repository-grounded reconnaissance of current `main`,
synchronized-current-main revalidation at `bc58072`, and an independent
Gemini architecture review returning APPROVE WITH NON-BLOCKING NOTES with
no blockers and no unresolved human architecture decisions. The review's
three non-blocking clarification findings (byte-limit overflow behavior,
artifact-reference absence versus dangling references, and zero-success
`UNSATISFIABLE`/`TIMED_OUT` handling) were validated against the repository
and incorporated in one consolidated revision, followed by a final
repository review verdict of READY FOR HUMAN ACCEPTANCE. The human
architecture owner then explicitly accepted the draft. Implementation
increments may now be planned within its boundaries.

## Context

Issue #34 (ADR-0011) completes the multi-child collaboration lifecycle:
atomic bounded wave acceptance, barrier resolution (`SATISFIED`,
`UNSATISFIABLE`, `TIMED_OUT`, terminal `CANCELLED`), residual closure, and
parent release through a released v2 continuation. What it deliberately does
not do is tell resumed Research what the children actually produced.

Current `main` already persists every authoritative ingredient, each in its
own store and contract:

- per-child authoritative `TerminalOutcome`
  (`packages/contracts/src/agent_contracts/terminal_completion.py`), including
  `terminal_status`, `safe_summary`, outcome identifier, and
  principal/agent binding;
- per-child durable `TaskResult`
  (`packages/contracts/src/agent_contracts/results.py`), including `output`
  and optional `sources`;
- sealed `StageArtifact` records with artifact references and provenance;
- per-task required-capability records and task lineage;
- `TaskContinuationV2` released continuation checkpoints;
- `ResolvedDelegationWave` snapshots binding accepted wave identity, barrier
  policy and parameters, canonical per-child `{status, outcome_id}` entries,
  counts, triggering execution identity, residual membership, and deadline
  policy;
- `ResumedContinuationContext`
  (`packages/contracts/src/agent_contracts/continuation_context.py`), whose
  v2 form carries parent input, the released continuation, the sealed stage
  artifact, bound root/assignment/fence identity, and the resolved wave —
  and whose `_validate_v2` explicitly rejects `child_outcome` and
  `child_result`, so no child result content, sources, capability, or child
  artifact payload reaches resumed Research today.

The Research resumed-v2 path
(`services/research_agent/src/research_agent/application/processor.py`)
reads parent input, the released continuation, and the sealed stage artifact,
then completes with a lifecycle-validation message. Its placeholder is
explicit: "Structured child-result aggregation remains Issue #35." Adverse
flows (all-fail, timeout, partial with residual closure) are validated
end-to-end, and every one of them terminates in the same placeholder.

The gap is therefore purely on the consumption side. Authoritative child
data exists but is never retrieved into resumed execution; no retrieval
contract, bundle schema, aggregation rule, attribution model, or
partial-failure representation exists. Filling that gap changes what the
platform promises to resumed specialists, what crosses the authenticated
resumption boundary, and what the console may later present — a consequential,
long-lived contract decision, not routine implementation.

## Decision

### 1. Platform-assembled authoritative contribution bundle

The Orchestrator assembles one bounded, typed, authoritative multi-child
contribution bundle per resumed v2 parent turn and supplies it as the
aggregation input to resumed Research. Research must not perform N+1 reads
and reconstruct authoritative collaboration state itself: N+1 reconstruction
lets each consumer derive a different view of the same wave, repeats fence
and binding validation outside the trusted boundary, and turns every future
consumer into a new consistency risk.

### 2. Full-membership representation

The bundle represents every child in immutable required wave membership, not
merely successful contributors. Successful children carry their authoritative
result and evidence. Failed, `claim_timed_out`, timed-out-wave,
unsatisfiable, and residual-closed (`ended / barrier_resolved`) children are
represented honestly from canonical state — with their terminal status and
outcome reference, and without fabricated result content. Silent omission of
required members is forbidden: a child in a legitimate canonical
adverse or non-contributing state stays explicitly represented, while an
unexpectedly missing, corrupt, incompatible, or inconsistent required
authoritative record is not a synthesizable gap and fails bundle assembly
closed.

### 3. Typed child contribution envelope

Each contribution is a provider-neutral typed record containing, as
appropriate to its canonical state:

- `child_task_id`;
- required capability;
- canonical terminal/contribution status;
- authoritative outcome identifier/reference;
- successful `TaskResult` content/output, only for genuinely successful
  contributions;
- authoritative `TaskResult` sources, preserved structurally;
- sanitized failure metadata, only where the canonical record defines it;
- bounded sealed-artifact reference/provenance, only as defined by the
  artifact policy (Decision 11).

Contributor and task provenance (child task identity, required capability,
outcome reference) is explicitly separated from runtime and executor
identity. Ordinary aggregation must not expose runtime principal IDs,
executor or replica agent IDs, credentials, assignment proofs, bearer
tokens, fencing secrets or proofs, raw exceptions, prompts, or operational
`AgentEvent` detail. The bundle upholds the same credential-safe boundary
as the existing continuation context, including
`check_no_credential_bearing_keys` discipline.

### 4. Deterministic membership ordering

Contributions appear in deterministic immutable required-wave-membership
order. Ordering or ranking by completion time, runtime identity, model
confidence, inferred quality, provider, or arrival order is forbidden: those
signals are unstable, unverifiable, or outside the platform's authority, and
any of them would make replay non-identical.

### 5. Barrier and lifecycle authority stays with Issue #34

Aggregation may consume authoritative barrier policy and resolution context
so the final result can truthfully explain partial or degraded
collaboration. It must never reinterpret or override Issue #34 authority:
`WAIT_ALL`, `PARTIAL`, `SATISFIED`, `UNSATISFIABLE`, `TIMED_OUT`,
`CANCELLED`, residual closure, parent release, fencing, recovery, and
first-authoritative-resolution-wins behavior remain exclusively governed by
ADR-0011. Issue #35 consumes resolved authoritative state only.

### 6. Resolution coverage

The design explicitly handles resumed v2 continuations for `SATISFIED`,
`UNSATISFIABLE`, and `TIMED_OUT` — all three reach resumed Research on
current `main`. A canonically resolved `UNSATISFIABLE` or `TIMED_OUT` wave
with zero successful child contributions still yields a valid
full-membership bundle and proceeds through deterministic synthesis, which
must represent that no successful specialist contribution exists without
fabricating one; this is distinct from assembly failure, which is reserved
for missing, corrupt, incompatible, or inconsistent authoritative state or
bundle-bound violations. `CANCELLED` remains terminal with no resumption
under existing Issue #34 authority and therefore does not become a
synthesis path.

### 7. Barrier-policy awareness without authority

The aggregation context may identify the authoritative barrier policy
(`WAIT_ALL`/`PARTIAL` with relevant resolved policy metadata, such as the
required-success fraction and count) so Research can describe the result
honestly — for example, distinguishing "two of three required successes"
from "all children successful." Aggregation is policy-aware for truthful
representation but policy-blind with respect to authority: it cannot decide
that the barrier should have resolved differently, re-evaluate the barrier,
or admit contributions outside required membership.

### 8. Synthesis authority split

The Orchestrator assembles authoritative data; the Research specialist
performs content synthesis. Content synthesis must not move into the
Orchestrator: the trusted boundary stays free of inference, ranking, and
prose generation, and remains testable with deterministic fixtures.

### 9. Deterministic structured synthesis baseline

The first implementation uses deterministic structured synthesis so
correctness, attribution, adverse outcomes, and acceptance tests remain
provider-neutral and reproducible. Future model-assisted synthesis may
consume the same authoritative bundle, but it must not define authoritative
lifecycle semantics, must preserve the structured provenance, must retain a
deterministic fallback, and is not required for initial Issue #35
acceptance.

### 10. v2-only scope

ADR-0012 and initial Issue #35 implementation apply to v2 multi-child
delegation waves. Issue #35 must not retrofit v1 single-child
collaboration. The observed v1 `/collaboration` presentation limitation
(single-child delegations reporting `has_collaboration: false`) is outside
this ADR and stays a console-presentation concern unless a later decision
explicitly widens #35's intake.

### 11. Artifact policy

Bounded artifact references and provenance are preferred over embedding
sealed child artifact payloads. The implementation must define explicitly:

- when artifact references are included in a contribution (at minimum, the
  references bound to the contribution's own outcome where the canonical
  record defines them);
- that no child artifact content is required for aggregation — references
  and provenance suffice for the baseline;
- size and boundedness rules consistent with the existing continuation
  envelope limits (`MAX_CONTINUATION_BYTES`, `MAX_CONTINUATION_CONTEXT_V2_BYTES`),
  so the bundle cannot become an unbounded envelope;
- fail-closed behavior when a required referenced artifact is missing or
  invalid: the contribution is marked unresolvable and assembly fails rather
  than substituting plausible content. Absence of an artifact reference is
  valid when no canonical authoritative record binds an artifact to that
  contribution or state — no artifact requirement is fabricated for failed,
  `claim_timed_out`, timed-out, `UNSATISFIABLE`, or residual-closed children
  when canonical state defines none — but an authoritatively bound reference
  must resolve and validate, and a missing, dangling, invalid, incompatible,
  or inconsistent referenced artifact fails assembly closed.

### 12. Sources and provenance

Child `TaskResult` source references are preserved structurally and
deterministically in membership order, without reordering, summarization, or
quality judgment. The final parent result must retain usable authoritative
source provenance from contributing children. Preserving a source reference
is not evaluating it: the Orchestrator must not rank sources, infer source
quality, or filter sources by inferred reliability. Source-quality
evaluation, if ever wanted, is separate future architecture, not Issue #35.

### 13. Consistency, replay, and fail-closed behavior

The Orchestrator validates bundle membership against immutable required
wave membership and assembles contributions only from canonical records
(`TerminalOutcome`, `TaskResult`, capability records, lineage, artifacts,
continuation, resolved wave). Missing, corrupt, incompatible, or
inconsistent required authoritative data fails closed rather than silently
disappearing or being replaced with plausible defaults. If the complete
valid full-membership bundle cannot fit within the defined byte limits,
assembly likewise fails closed: required members, sources, provenance, and
contribution records must not be silently truncated, summarized, dropped,
reordered, or selectively omitted merely to fit. Exact replay —
same wave, same assignment and fence lineage — produces the same
authoritative contribution interpretation, consistent with the
first-authoritative-resolution-wins precedent.

### 14. Durability without a second aggregate store

No second authoritative aggregate-result store is created unless current
repository constraints prove one necessary. The contribution bundle is
authoritative *input* to resumed parent execution. The existing fenced
parent completion remains the single authoritative commit point for the
parent's final durable `TaskResult`, which must carry the structured
aggregation and its provenance. This preserves exactly-once parent outcome
semantics and avoids a parallel result authority that could disagree with
canonical projection.

## Consequences and tradeoffs

Benefits:

- Resumed Research finally receives what its children actually produced,
  closing the explicit placeholder without weakening any lifecycle control.
- One platform-owned bundle gives every consumer the same interpretation of
  the same wave; replay and audit behave uniformly.
- Full-membership representation makes partial, failed, and residual-closed
  collaboration legible instead of silently dropping inconvenient children.
- Deterministic synthesis keeps acceptance provider-neutral, reproducible,
  and runnable without model credentials in CI.
- Contributor/task provenance stays structural and separate from
  runtime/executor identity, preserving the credential-safe and
  least-privilege posture.

Costs and limitations:

- A new shared bundle contract must be versioned and maintained alongside
  the continuation and wave contracts.
- Membership-order determinism and fail-closed assembly add validation code
  on the resumption path.
- The bundle duplicates references to records that remain authoritative
  elsewhere; readers must treat it as input, never as a second source of
  lifecycle truth.
- Size discipline is a permanent constraint: sources, outcomes, and
  references are bounded, and artifact content stays out by default.
- v1 single-child collaboration remains unaggregated; the console must
  continue to distinguish "no collaboration" from "v1 delegation."

## Alternatives considered

### A. Agent-side N+1 authoritative reconstruction

Research reads each child's outcome, result, capability, and artifacts
itself and reconstructs the wave. Rejected. It duplicates fence and binding
validation outside the trusted boundary, lets consumers diverge on the same
wave, and turns every future consumer into a new consistency risk. This is
the alternative the human decision explicitly rules out.

### B. Successful-children-only bundle

Simpler schema and smaller envelope. Rejected. It hides required members,
misrepresents partial and adverse waves, and destroys the honest
representation the barrier semantics require. A synthesizer that cannot see
failures cannot describe degraded collaboration truthfully.

### C. Using agent.events as aggregation authority

Operational events already carry task IDs and outcomes observationally.
Rejected. ADR-0011 and the Issue #35 scope statement both forbid treating
observational telemetry as authoritative lifecycle, permission, or
evidence-authority truth. Events remain #36 territory.

### D. Orchestrator-side content synthesis

The trusted boundary would generate prose or rankings from child results.
Rejected. It moves inference into the authority boundary, breaks
deterministic fixture testing, and creates model-dependent authoritative
behavior. Synthesis stays with the specialist.

### E. LLM-only synthesis without a structured baseline

Faster to prototype and potentially richer prose. Rejected for the initial
implementation. It cannot be acceptance-tested deterministically, depends on
provider credentials and behavior, and risks redefining lifecycle semantics
in prose. Model-assisted synthesis remains a future consumer of the same
bundle, with deterministic fallback retained.

### F. Embedding all child artifact payloads

Maximal fidelity for the synthesizer. Rejected. Payloads are unbounded,
often redundant with result content, and would blow the continuation
envelope discipline. References plus provenance suffice; content stays
addressable through existing artifact reads.

### G. Silently omitting corrupt or missing required contributions

Keeps the happy path green when records are damaged. Rejected. It replaces
fail-closed with plausible-defaults fabrication — the exact failure mode
the authoritative store exists to prevent. Missing or corrupt required data
fails assembly, loudly.

### H. Executor/runtime identity as contributor identity

`bound_agent_id`, principal ID, or replica identity as the attribution key.
Rejected. Runtime identity is credential-adjacent, replica-unstable
(research-agent-1 vs research-agent-2 is a scheduling accident, not a
contribution fact, as live evidence confirmed), and must never leak into
aggregated output. Attribution keys on child task identity and required
capability only.

## Issue #35 implementation implications

Implementation increments may be planned within this ADR's boundaries only
after acceptance. Expected shape, without prescribing file layout:

1. A versioned contribution-bundle contract beside the continuation and wave
   contracts, with canonical JSON, byte bounds, and credential-bearing-key
   discipline.
2. An Orchestrator assembly seam on the resumed-v2 path that validates
   membership against the immutable required-child set and reads only
   canonical records.
3. A deterministic structured synthesis in the Research resumed-v2 path that
   consumes the bundle, preserves provenance, and replaces the placeholder
   output.
4. Contract tests for the envelope (valid/invalid membership, adverse
   statuses, ordering determinism, size bounds, no-identity-leakage).
5. End-to-end tests for all-successful, mixed, `UNSATISFIABLE`, `TIMED_OUT`,
   and `PARTIAL`-with-residual-closure waves, asserting structured output,
   source preservation, and honest adverse representation.
6. Regression coverage proving #33/#34 behavior unchanged, including the
   existing isolation tests that currently assert zero child-result reads
   (they become positive coverage of the new seam).

## Verification and acceptance strategy

Acceptance must demonstrate, at minimum:

- all children successful: bundle carries every result, output, and source;
  parent result attributes each contribution to its child task and
  capability;
- mixed success/failure: failed and `claim_timed_out` children represented
  by status and outcome reference with no fabricated content;
- `UNSATISFIABLE`: honest unsatisfiability representation, residual members
  marked closed;
- `TIMED_OUT`: frozen-deadline resolution represented, no post-resolution
  contribution admitted;
- `PARTIAL` with residual closure: threshold-relative success described
  from resolved policy metadata (`required_success_fraction/count`);
- source preservation: child `sources` survive structurally and in order
  into the parent result;
- capability/task attribution present; runtime/executor identity absent
  (assert exact absence of principal IDs, agent IDs, proofs, tokens);
- ordering determinism: identical wave replays yield identical bundle and
  identical structured output;
- missing/corrupt authoritative records fail closed at assembly;
- replay/idempotency: repeated resumption returns the same interpretation
  without duplication;
- existing #33/#34 suites remain green, including adverse-lifecycle demos.

External deployment testing after acceptance is useful validation context
but is not architecture authority and must not determine the contract.

## Boundaries

- Issue #35 owns: the authoritative contribution assembly contract,
  aggregation input to resumed Research, deterministic structured synthesis,
  contributor/task attribution, source and evidence provenance, and honest
  partial/adverse representation.
- Issue #36 owns observational tracing (runtime/executor correlation,
  operational telemetry). Tracing may display bundle identifiers but can
  never become aggregation authority.
- Issue #37 owns read-only console presentation of the structured
  aggregation #35 produces. Neither #36 nor #37 may become authoritative for
  aggregation, and #37 must not drive bundle contents.
- Out of scope: v1 single-child retrofit, model-assisted synthesis as a
  requirement, source-quality evaluation, result ranking, and any change to
  #34 lifecycle authority.

## Acceptance record

Accepted on 2026-11-29 by explicit human decision ("I accept the draft
based on your explanation and recommendation"), following
repository-grounded reconnaissance, synchronized-current-main revalidation
at `bc58072`, independent Gemini review (APPROVE WITH NON-BLOCKING NOTES,
no blockers), validation and incorporation of its three non-blocking
clarifications, and a final READY FOR HUMAN ACCEPTANCE review verdict.
ADR-0012 is the governing architecture for GitHub Issue #35.
Implementation increments may now be planned within its accepted
boundaries; each implementation PR must link back to Issue #35 and this
ADR.
