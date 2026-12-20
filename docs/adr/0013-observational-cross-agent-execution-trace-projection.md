# ADR 0013: Observational Cross-Agent Execution Trace Projection

Status: Accepted
Date accepted: 2026-11-30
Related issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/36
Supersedes: N/A
Partially superseded by: [ADR 0017](0017-execution-story-minimal-governed-operator-projection.md), only for
Decision 11 and its field source-of-truth table, and only for the new trace contract version (v2). Trace v1 is
unchanged and this ADR otherwise remains in force.

## Review status

**Accepted** — final human acceptance was granted by the human
maintainer (Tom Halsan) on 2026-11-30. Implementation must follow
this accepted ADR and remains separately gated; acceptance authorizes
the architecture, not an implementation.

- Independent Gemini (Neon High) architecture review occurred after the
  initial Proposed draft. Its verdict was **REVISE BEFORE ACCEPTANCE**,
  with four blocking findings plus high-priority and lower-priority
  observations.
- Every material Neon finding was subsequently validated against the
  live local repository baseline at
  `2a70b12e6e8d2593e65cee6e98d9d71aae4d639d`. Validation supported
  BLK-01 (narrowed) and BLK-02, partially supported BLK-03 and BLK-04,
  and narrowed or rejected unsupported subclaims; HP-02 and the HP-04
  core were supported, HP-01 and HP-03 partially supported.
- This revision incorporates only repository-supported corrections.
  Neon informed the revision but did not accept the ADR, and no
  post-revision Neon rereview has occurred at that point.
- A post-revision Gemini (Neon High) confirmation review subsequently
  occurred. Its verdict was **READY FOR HUMAN ACCEPTANCE WITH
  NON-BLOCKING EDITS**: all four original blocking findings and
  HP-01 through HP-04 were confirmed CLOSED, no new blocking findings
  were reported, and only the localized non-blocking consistency
  edits applied in this final polish pass were identified.
- The architecture direction was provisionally approved by explicit
  human planning decision on 2026-11-30 as the direction to propose,
  following repository-grounded architecture reconnaissance.
- The full review chain to acceptance was: prospective ADR drafting;
  independent Gemini (Neon High) adversarial architecture review with
  verdict REVISE BEFORE ACCEPTANCE; validation of Neon's material
  findings against repository baseline
  `2a70b12e6e8d2593e65cee6e98d9d71aae4d639d`; bounded ADR revision
  incorporating only repository-supported findings; Gemini (Neon High)
  confirmation review with verdict READY FOR HUMAN ACCEPTANCE WITH
  NON-BLOCKING EDITS; closure of BLK-01 through BLK-04 and HP-01
  through HP-04; final bounded non-blocking consistency polish; and
  explicit final acceptance by the human maintainer on 2026-11-30.
- Gemini Neon informed the decision but did not make the acceptance
  decision. Muse performed repository-grounded drafting and validation
  but did not make the acceptance decision. Human acceptance is
  authoritative.
- No implementation is authorized beyond what this accepted ADR
  permits, and implementation remains separately gated.
- No acceptance date beyond 2026-11-30, implementation PR, or test
  result is recorded here because none exists.

This ADR supplements, and must not be read as reopening or weakening,
[ADR-0005](0005-canonical-task-scoped-inference-fallback-history.md),
[ADR-0006](0006-platform-governed-task-lineage-and-bounded-delegation-authority.md),
[ADR-0007](0007-durable-task-continuations-and-platform-governed-asynchronous-resumption.md),
and
[ADR-0012](0012-authoritative-multi-child-specialist-result-aggregation.md).

It deliberately narrows the observational projection contemplated by
ADR-0007 (Decision 14) in two repository-validated respects, without
superseding ADR-0007's lifecycle architecture: ADR-0007 names a
routing decision identifier, but the current `RoutingDecision`
contract has no such identifier, so this ADR fabricates none; and
ADR-0007 contemplated authenticated runtime-principal correlation,
but no accepted public-safe principal alias exists, so trace v1 omits
principal correlation.

## Context

Issue #36 owns observational tracing through identifiers produced by
authoritative records and safe operational emitters. Per ADR-0007
(Decision 14, issue boundary), tracing may correlate and display those
identifiers but can never become authoritative lineage, task state,
completion, dependency, continuation, or claim state.

The trace must never become authoritative for any of the following, each
of which remains governed by its existing ADR:

- task existence;
- lineage;
- parent/child membership;
- task state;
- assignment or claim ownership;
- fencing;
- continuation state;
- dependency satisfaction;
- barrier resolution (Issue #34 / ADR-0011 authority);
- completion;
- recovery;
- result aggregation (Issue #35 / ADR-0012 authority).

### Verified current-main repository facts

The following facts were verified against current `main` (HEAD
`2a70b12`) and ground the decisions below. Paths are given relative to
the repository root.

**Lineage identity.** `TaskRequested` in
`packages/contracts/src/agent_contracts/messages.py` carries `task_id`,
`root_task_id`, and `parent_task_id` (version 2; roots require
`root_task_id == task_id` and `parent_task_id is None`). Durable forward
lineage (`task_id`, `root_task_id`, `parent_task_id`) is queryable by
`task_id` through `AuthoritativeTaskStore` / `RedisGateway`,
independently of the transient queue payload and of bounded
`agent.events` history (ADR-0006, items 13–14).

**Assignment contract.** `TaskAssignment` in
`packages/contracts/src/agent_contracts/task_assignment.py` carries
`assignment_id`, `claim_id`, `task_id`, `root_task_id`, `turn_id`,
`runtime_principal_id`, `bound_agent_id`, `execution_kind`,
`assigned_capability`, `fencing_epoch`, claim timestamps, task-input and
continuation references, and an optional `continuation_version`. Its
docstring states it is a private, versioned record returned only over
the authenticated claim response; it never carries detached assignment
proof and never carries mutable acknowledgement state. It is a
protected, authenticated claim-response contract — it is not retained
as a separate immutable durable assignment record.

**Live claim retirement.** The live claim record (`task.claim:{task_id}`,
backed by `ActiveClaim` in
`packages/contracts/src/agent_contracts/active_claim.py`) is retired or
deleted through lifecycle operations in
`services/orchestrator/src/orchestrator/infrastructure/redis_adapter.py`
(claim read, retire, and expiry paths around `task.claim`,
`task.claim_deadline`, and `task.claim_expiry` keys). Once the
assignment retires, the live binding between `turn_id` and the active
claim no longer exists.

**Turn-identity retention gap.** `turn_id` is not retained in
`TerminalOutcome`, `CompletionRecord`, or `AssignmentCompletionRecord`
(all in
`packages/contracts/src/agent_contracts/terminal_completion.py`),
`RecoveryDecisionRecord` (in
`packages/contracts/src/agent_contracts/recovery.py`),
`ClaimExpiryRecord` (in
`packages/contracts/src/agent_contracts/claim_expiry.py`), or
`AssignmentYieldRecord` (in
`packages/contracts/src/agent_contracts/delegation_proposal.py`).
`AssignmentYieldRecord` is the authoritative audit record created when
an active assignment yields its turn for delegation, persisted at
`task.assignment_yield:{parent_task_id}:{assignment_id}`; it retains
`assignment_id`, `parent_task_id`, `principal_id`, `proposal_id`,
`child_task_id`, `delegation_decision_id`, `yielded_at`,
`yield_reason`, and `continuation_version`, but not `turn_id`,
`claim_id`, `fencing_epoch`, or `bound_agent_id`. `TaskAssignment`
carries `turn_id` while the assignment is live; after accepted
delegation the yield record preserves `assignment_id` and delegation
correlation but not `turn_id`. `assignment_id` (or
`expired_assignment_id`) therefore survives across more durable
retired-turn and audit records than `turn_id` does, and is the
strongest current durable retired-turn correlation handle. A
completed non-delegating turn may permanently lose `turn_id` once
bounded telemetry ages out.

**Operational telemetry identity.** `InferenceExecutionTelemetry`,
`FallbackTransition`, and `AgentEvent` (all in
`packages/contracts/src/agent_contracts/messages.py`) can carry
optional `turn_id`, `assignment_id`, `execution_kind`, and
`continuation_version`. This telemetry is the only post-retirement
source of `turn_id`, and it is bounded and best-effort (below).

**Proposal and decision identifiers.** `proposal_id` is caller-generated
but platform-validated and authoritatively bound after acceptance;
`delegation_decision_id` is platform-generated and authoritatively
bound (see `DelegationProposal` / accepted-delegation records in
`packages/contracts/src/agent_contracts/delegation_proposal.py`).

**No routing identifier.** The current `RoutingDecision` contract (in
`packages/contracts/src/agent_contracts/routing.py`) carries `task_id`,
classification, candidates, selection, dispatch target, rationale, and
timestamp — it has no `routing_decision_id`. No such identifier exists
on current `main`.

**Read authorization posture.** Current task result, routing, telemetry,
children, collaboration, agent, event, and candidate reads are
anonymous. Continuation-context and child-input reads are authenticated
and assignment-proof-bound. No authenticated operator-facing read
authorization abstraction currently exists: Bearer credential
verification and `RuntimePrincipal` identity exist (see
`get_current_runtime_principal` in
`services/orchestrator/src/orchestrator/presentation/api.py`), and
`recovery_operator` and `wave_cancel_operator` (see
`services/orchestrator/src/orchestrator/domain/principal.py` and the
claim/recovery/cancellation use cases in
`services/orchestrator/src/orchestrator/application/use_cases.py`)
authorize narrow mutation paths, not general observability reads.

**No principal alias.** No public-safe runtime-principal correlation
alias currently exists. (`bound_agent_id` on the assignment provides
platform-associated executor correlation without exposing the
principal.)

**Bounded event log.** `agent.events` is a bounded (`maxlen=500,
approximate=True`), best-effort operational event log under ADR-0005 —
not an audit ledger and not authoritative state. Only validated
structured sanitized telemetry fields may cross from it into a trace;
`AgentEvent.detail` is strictly excluded (ADR-0005, Decision 4 and
section 8).

Older ADR Context statements describing pre-implementation repository
state must not be read as claims about current `main`. The facts above
were re-verified; where this ADR restates a governing decision, the
governing ADR remains the authority.

## Decision

Issue #36 creates a strictly observational, read-only cross-agent
execution trace projection assembled from existing authoritative records
and bounded sanitized telemetry.

### Decision 1: strictly observational read projection

The trace is a read projection only. It introduces:

- no trace writer;
- no durable trace record or secondary trace store;
- no event-sourced authority;
- no new root-wide index;
- no lifecycle mutation.

The assembler reads; it never writes lifecycle, lineage, membership,
completion, recovery, or aggregation state.

### Decision 2: one preferred source per field

A source-of-truth map governs every traced field: exactly one preferred
source, with authoritative structure and lifecycle always outranking
operational evidence.

Authoritative structure and lifecycle must come from the appropriate
durable records, including as applicable:

- lineage and parent/child membership;
- routing records;
- delegation proposal and decision records;
- assignment, yield, completion, expiry, and recovery audit records;
- continuations;
- accepted and resolved collaboration waves;
- canonical terminal outcomes;
- authoritative collaboration lifecycle state.

Operational evidence may come only from validated sanitized telemetry
such as inference attempts, fallback transitions, and bounded stream
ordering where justified, attached to turns only under the Decision 5
join contract.

The collaboration tree or terminal state must never be reconstructed
from `agent.events`.

The field source-of-truth table under Decision 11 is the binding
enumeration of this map: one preferred source per response field, and
a separate explicit list of records read for validation but not
projected.

### Decision 3: bounded root traversal, no root-wide index

The assembler uses the accepted v0.6 depth-1 and single-wave bounds
(ADR-0006, items 7 and 10) plus authoritative parent-to-child
membership to assemble a root trace: read the root, read its
authoritative children, stop. No root-wide index is introduced merely
for convenience.

Any future deeper or multi-wave execution policy must separately
reassess trace traversal and indexing. Deeper representation (ADR-0006,
item 6) does not imply deeper traversal permission.

### Decision 4: authenticated operator-facing endpoint

The rich trace is not anonymous and is not automatically exposed
through the Prototype Console.

Proposed route shape:

```text
GET /api/tasks/{root_task_id}/trace
```

Authorization model:

- existing Bearer credential verification and `RuntimePrincipal`
  identity are reused;
- a new narrow `trace_reader` capability authorizes this read;
- no assignment proof is required for trace reading;
- assignment ownership does not grant trace-read authority;
- ordinary task execution capabilities do not grant trace-read
  authority;
- `recovery_operator` and `wave_cancel_operator` are not overloaded as
  read roles.

The exact spelling of the capability may be changed only if current
repository naming conventions demonstrate a better equivalent. No
better equivalent was found on current `main`: `principal.py` uses
lowercase capability tokens (`general`, `research`, `analysis`,
`recovery_operator`, `wave_cancel_operator`), and `trace_reader`
follows that same convention, so no deviation is proposed.

Root-anchored lookup semantics (repository-validated):

- Task identifiers are arbitrary non-empty strings on current `main`
  (platform-minted `task-analysis-*` children alongside test and legacy
  shapes); no UUID-only validation is introduced by this ADR.
- Syntactically invalid identifiers are rejected with the existing
  architecture-consistent client-error behavior; unknown root
  identifiers return the existing not-found behavior. Where current
  conventions do not settle an exact status-code mapping, the bounded
  implementation contract defines the presentation mapping without
  changing these semantic requirements.
- An existing child task identifier supplied to the root-scoped
  endpoint is rejected. The endpoint never silently redirects or climbs
  from a child to its root.
- Root identity is confirmed authoritatively by lineage:
  `root_task_id == task_id` and `parent_task_id` absent.

Authorization scope (repository-validated): `trace_reader` does not yet
exist in the current recognized capability set; it is introduced by the
future Issue #36 implementation. Current `RuntimePrincipal`
capability authorization is principal-global, not per-root, so
`trace_reader` is a platform-wide operator capability in v1. It must
not be issued to ordinary Worker, Research, or Analysis runtime
credentials merely because those principals are authenticated; issuance
is a least-privilege operational and configuration decision. No
per-root ACL is introduced by this ADR.

### Decision 5: durable and operational turn correlation

Use `assignment_id` as the durable retired-turn correlation handle.
It is the strongest current durable retired-turn correlation handle:
it survives in yield, completion, expiry, and delegation records after
the live claim (and its `turn_id` binding) is retired.
Include `turn_id` only when it remains genuinely available from an
active claim or bounded operational telemetry.

Fencing validation occurs only where an authoritative source retains
fencing evidence: the active claim and durable fence record while a
turn is live; `expired_fencing_epoch` in expiry and recovery audit
records and the delegation grant's fencing epoch after retirement.
A missing retired-turn fencing epoch is never reconstructed, and
absence remains absence. `fencing_epoch` observed through the trace
grants no authority.

Deterministic telemetry attachment rules:

- Telemetry may attach to a specific execution turn only when
  `task_id` matches the authoritative task, `assignment_id` is
  present, and `assignment_id` matches authoritative
  assignment or audit evidence for that task.
- `turn_id` may corroborate an attached turn when present, but it
  never independently authorizes attachment after durable `turn_id`
  has been lost.
- Joining a turn on `task_id` alone or on `turn_id` alone is
  prohibited. Attaching telemetry carrying an unknown or stale
  `assignment_id` to a different assignment after recovery or
  reassignment is prohibited.
- When telemetry exists for the task but its `assignment_id` is
  absent, unrecognized for that task, or otherwise ambiguous, keep it
  unattached at task level where safe and useful, and mark operational
  telemetry completeness `partial`. Never silently discard it as though
  never recorded, and never fabricate a turn to hold it.
- Legacy and replayed or stale events are admitted only where they
  cannot cause cross-turn misattribution, consistently with ADR-0005
  grouping and deduplication semantics.
- Each resumed continuation attaches telemetry only to its own
  authoritative `assignment_id`. Telemetry carrying an
  `assignment_id` that corresponds to a retired or expired
  assignment may attach only to that retired turn, and only when
  authoritative audit evidence establishes that
  assignment-to-task relationship; it must never attach to a later
  reassigned execution merely because `task_id` matches. No composite
  authority identifier is introduced.

When a historical `turn_id` is unavailable, represent that honestly
with a bounded status such as:

```text
turn_identity_status = "not_retained"
```

Do not fabricate or derive a replacement `turn_id`.

### Decision 6: omit runtime-principal correlation in trace v1

Trace version 1 must not expose any raw authenticated-principal
identity, by semantics rather than by spelling. The semantic
prohibition covers, at minimum, the verified field spellings and
aliases on current `main`: `runtime_principal_id`,
`operator_principal_id`, bare `principal_id` (yield and expiry audit
records), `issued_to_principal_id` (delegation grants), the accepted
legacy `runtime_principal_id` alias in claim-expiry deserialization,
credential subjects, authentication subjects, and principal digests.
No newly generated principal alias may cross the boundary either. No
public-safe principal alias exists today, and `bound_agent_id`
already provides useful platform-associated executor correlation.

This semantic rule uses exact known-field and alias enumeration, not
broad substring matching: no `actor_*`, `subject_*`, or `caller_*`
contract fields exist on current `main`, and substring rules over
`principal`, `actor`, or `subject` could incorrectly reject allowed
executor-agent identifiers. `bound_agent_id`, `selected_agent_id`,
`dispatch_target`, and ordinary `agent_id` remain outside this
principal deny rule unless another existing trace rule excludes them.

A future trace-contract version or ADR may introduce an opaque
public-safe principal alias only after a demonstrated operational need
and explicit privacy/lifecycle review.

### Decision 7: restricted operator correlation fields

The authenticated operator trace may include the following identifiers
and bounded status fields only when genuinely present in authoritative
records, each from its single preferred source (see the
source-of-truth table below):

- `assignment_id` — durable retired-turn handle (yield, completion,
  expiry, and delegation records; active claim record while live);
- `expired_assignment_id` — only where recovery contracts genuinely
  use it (never normalized into `assignment_id`; the `expired_`
  prefix is load-bearing provenance);
- `claim_id` — only when a live or audit record retains it;
  pre-assignment `claim_timed_out` has no real `claim_id` and none is
  fabricated to satisfy the schema;
- `expired_claim_id` — only where recovery contracts genuinely use
  it (expiry records retain `claim_id` under its own name);
- `fencing_epoch` — only where an authoritative source retains it
  (active claim and durable fence record while live);
- `expired_fencing_epoch` — only where expiry, recovery, or grant
  records genuinely retain it;
- `continuation_version`;
- `bound_agent_id` — only when retained in the active claim record
  or retired audit records;
- `completion_command_id`;
- `outcome_id`;
- `recovery_decision_id`;
- `proposal_id`;
- `delegation_decision_id`;
- `wave_id` — only where an accepted or resolved wave, or a
  versioned continuation, genuinely binds it;
- terminal status and safe bounded failure or status codes or fixed
  safe summaries — only the closed vocabularies validated on current
  `main` (completion failure codes and safe summaries, constrained
  recovery dispositions and statuses);
- routing selection identifiers (classification, required
  capabilities, selected executor identifiers) — only the structured
  identifiers, never rationale or candidate dictionaries.

State explicitly in the contract: these are correlation identifiers
and bounded status values, not credentials; possession of them grants
no authority; `claim_id` in particular is correlation data only and is
not authentication, proof, ownership, or fencing authority; they must
not be added to anonymous endpoints by this ADR; absence must remain
absence, and identifiers absent on legitimate paths (a lost
`turn_id`, a pre-assignment timeout with no claim, a retired turn
with no retained fence) remain absent; proof material
(`assignment_proof`, `proof_digest`) must never accompany them.

No identifier is added to the response merely because its record is
read for consistency validation. In particular the trace fabricates
neither `routing_decision_id`, nor `contribution_bundle_id`, nor any
wave-resolution, barrier, or rejected-proposal identifier: none exists
as an authoritative record on current `main`.

### Decision 8: no invented routing_decision_id

The current repository has no `routing_decision_id`. Trace routing
through the authoritative routing record associated with `task_id`. Do
not synthesize, hash, alias, or otherwise fabricate a
routing identifier.

A future separate decision may add a routing identifier only if a
proven need arises for multiple durable routing decisions, independent
routing idempotency, or another concrete repository requirement.

### Decision 9: separate structural and telemetry completeness

Define two separate status dimensions and use their exact names
consistently.

Authoritative structural status vocabulary:

- `complete` — all expected authoritative records for the bounded
  collaboration are present and mutually consistent;
- `in_progress` — the collaboration has not reached a canonical
  terminal configuration and the records present are consistent so
  far;
- `unavailable` — expected authoritative records are missing, corrupt,
  contradictory, cross-root mismatched, membership-disagreeing,
  fence-inconsistent, or in an impossible lifecycle combination.

Operational telemetry status vocabulary:

- `complete` — telemetry covers the traced turns without gaps;
- `partial` — some telemetry is present but gaps or conflicts exist;
- `aged_out` — the authoritative trace is valid but the corresponding
  operational telemetry has rolled off the bounded stream;
- `not_recorded` — no inference telemetry is recorded or observable
  for the traced scope within the evidence available to the
  projection (for example, a path that emits none).

An authoritative contradiction, corruption, cross-root mismatch,
membership disagreement, fence inconsistency, or impossible lifecycle
combination must fail closed. Missing or aged-out bounded operational
telemetry must not invalidate an otherwise valid authoritative trace;
it changes only telemetry completeness. Do not use the word `partial`
to conceal authoritative inconsistency.

Structural completeness consumes — never reinterprets — the
authoritative resolved barrier and collaboration state owned by
ADR-0011 and ADR-0012. Valid residual, cancelled, quorum, and timeout
configurations (including residual `ended / barrier_resolved` members
and contribution-less `CANCELLED` waves) are canonical collaboration
states, not corruption, and must never be classified structural
`unavailable` merely because every accepted child is not in the same
ordinary terminal state. Only genuinely contradictory, corrupt,
cross-root-mismatched, membership-disagreeing, fence-inconsistent, or
impossible lifecycle combinations fail closed.

Telemetry completeness preserves ADR-0005 semantics. The trace-level
`not_recorded` value maps to the existing `no_inference_recorded`
projection outcome (zero matching events with no durable terminal
evidence); `aged_out` continues to require durable terminal evidence
that telemetry once had a turn to belong to. Where repository evidence
cannot prove whether zero matching events mean aged-out or
never-recorded, the trace must not claim the stronger distinction.
Telemetry that exists for the task but cannot be safely attached to a
turn (absent, unrecognized, or ambiguous `assignment_id`) stays
unattached at task level and marks telemetry completeness `partial`,
never structural `unavailable`.

### Decision 10: bounded sequential reads with final revalidation

The assembler must:

1. establish root lineage (`task.lineage:{root}`, confirming
   `root_task_id == task_id` with `parent_task_id` absent);
2. read authoritative child membership (`task.children:{root}`);
3. read each child's authoritative lineage and lifecycle records
   (`task.lineage`, `task.status`, active-claim presence);
4. read applicable routing (`task.routing`), delegation proposal and
   decision records and sets, assignment and yield audit records,
   continuation records and the continuation-latest pointer,
   terminal outcomes, completion-command and assignment-completion
   records, claim-expiry records, recovery-decision records, and
   accepted and resolved collaboration and wave records;
5. assemble a candidate trace;
6. reread before returning, at minimum: root lineage, child
   membership, each touched task status, active-claim presence or
   absence together with the durable fencing epoch
   (`task.fence:{task}`), the continuation-latest pointer and each
   versioned continuation record read, and every outcome, completion,
   assignment-completion, yield, expiry, recovery, proposal,
   decision, wave, and resolution record the candidate relies on;
7. return only if the revalidated values still match.

Revalidation covers continued presence with unchanged identity and
content where a record was observed, continued absence where absence
was relied upon, and unchanged membership of authoritative sets and
lists where membership was relied upon — across outcomes, completion
and assignment-completion records, yields, expiries, recovery
decisions, delegation proposals and decisions, wave and resolution
records, and parent-to-child membership. Absence revalidation matters
precisely for legitimate paths that never advance the task fence,
such as pre-assignment `claim_timed_out`, where no new durable epoch
distinguishes before from after: a record appearing where absence was
observed fails closed the same way a changed record does. Nothing
here claims snapshot isolation, and no generation counter, snapshot
writer, or transaction is introduced.

This reread set exists to defeat the validated ABA case: no active
claim, then a claim, then completion or expiry, then no active claim
again. Equality of `task.claim` absence before and after assembly is
not sufficient revalidation, because claim retirement deletes the live
claim key while the transition necessarily creates durable evidence
(outcome and completion records; or expiry and recovery records; or a
yield record with a successor child). The projection must revalidate
that durable lifecycle evidence, not merely the ephemeral active-claim
pointer. The durable fence record persists across claim retirement and
is monotonic per task, which makes a retired-then-reclaimed turn
detectable; nothing here claims snapshot isolation or
transactionally consistent multi-key reads.

Before returning, the assembler must check cross-record fail-closed
invariants sufficient to catch incompatible combinations, including:
an active claim coexisting with a terminal outcome for the same turn;
root lineage or child membership changed during assembly; an expected
continuation version changed; completion, yield, expiry, or recovery
audit evidence changed; accepted or resolved collaboration state
(including wave resolution) changed; and any cross-root or
parent-membership inconsistency. Any hit fails closed as structural
`unavailable` with no trace body.

The actual guarantee is therefore: bounded sequential assembly, an
explicit before-and-after authoritative revalidation over the
enumerated record set, detection of relevant lifecycle changes through
durable records and cross-record invariants, and fail-closed behavior
whenever consistency cannot be established. No new writer,
transaction, snapshot key, lifecycle revision counter, or root-wide
index is introduced.

### Decision 11: explicit privacy allowlist and hard denylist

The trace response uses an explicit allowlist: only the fields named in
Decision 7 (each from its single preferred source per the
source-of-truth table below), structural lineage and task identifiers,
the two completeness vocabularies, and validated structured sanitized
telemetry fields. Records read solely for consistency validation —
wave and barrier state, contribution and aggregation inputs, recovery
and routing records, and comparable audit material — are not
automatically projected; only their allowlisted identifiers cross the
boundary, and payload content stays behind.

The hard denylist must include at minimum:

- `AgentEvent.detail`;
- `TaskRequested.prompt`;
- `TaskInput` content;
- `TaskResult.output`;
- specialist contribution text;
- evidence and source content;
- source URLs and source metadata, unless a later explicit safe
  contract authorizes particular fields;
- artifact payloads;
- continuation context/control payloads;
- unrestricted routing dictionaries (including `candidates_evaluated`);
- unrestricted event dictionaries;
- `assignment_proof`;
- `proof_digest` (independently prohibited alongside the principal
  rule);
- Bearer tokens and authorization headers;
- credentials, credential configuration, and credential subjects;
- all raw authenticated-principal identities by semantics, enumerated
  at minimum as `runtime_principal_id`, `operator_principal_id`,
  bare `principal_id`, `issued_to_principal_id`, the legacy
  claim-expiry `runtime_principal_id` alias, credential subjects,
  authentication subjects, and principal digests, with no substring
  matching over `principal`, `actor`, or `subject`;
- raw authentication claims;
- raw exceptions and tracebacks;
- provider response bodies;
- credential-bearing URLs or metadata.

Trace v1 exposes only structured, fixed, enum-like,
regex-constrained, or otherwise explicitly sanitized fields. Unconstrained
free-text diagnostic and rationale fields are excluded unless a
separately reviewed sanitization contract exists — including
`RoutingDecision.rationale`, the free-text routing provenance reasons
(`final_selection_reason`, `deterministic_assessment_reason`,
`advisor_reason`), and any raw error or reason strings outside a
closed safe vocabulary. Preserved as safe are the closed and fixed
fields validated on current `main`: the single-literal yield reason,
fixed safe summaries, allowlisted safe failure codes, and constrained
recovery dispositions and statuses.

Only validated structured sanitized telemetry fields may cross from
`agent.events`. Nested forbidden-field scanning (including
delimiter/case-alias comparison consistent with existing
credential-bearing-key discipline) must reject a trace that would carry
any denylisted field. Existing sensitive-key scanning inspects key
names, not arbitrary values, and does not by itself make free-text
values safe for projection.

### Field source-of-truth table (trace v1)

Every externally returned trace field has exactly one preferred
source. Active versus retired sources differ where the live claim is
gone; absence on a legitimate path stays absent.

| Response field | Meaning | Preferred source | Active / retired | Cardinality | Restricted? |
|---|---|---|---|---|---|
| `task_id` | authoritative task identity | `task.lineage:{task}` | same both | required | no |
| `root_task_id` | authoritative lineage | `task.lineage:{task}` | same both | required | no |
| `parent_task_id` | authoritative lineage | `task.lineage:{task}` | same both | absent for roots; required for children | no |
| `child_task_id` | delegation membership | authoritative child membership / accepted delegation records | both | path-specific; absent for non-delegating tasks | no |
| `assignment_id` | durable turn handle | `task.claim:{task}` while live; retired: yield, completion, assignment-completion, and delegation records, and `ClaimExpiryRecord.assignment_id` | both | required per turn | operator correlation |
| `expired_assignment_id` | retired turn handle | recovery-decision records | retired only | path-specific | operator correlation |
| `claim_id` | live/audit turn binding | `task.claim:{task}`; audit records where retained | both | optional (absent pre-assignment) | operator correlation |
| `expired_claim_id` | retired claim binding | recovery-decision records | retired only | path-specific | operator correlation |
| `fencing_epoch` | fence correlation | active claim record and `task.fence:{task}` | active | optional | operator correlation |
| `expired_fencing_epoch` | retired fence correlation | expiry, recovery, and grant records | retired only | path-specific | operator correlation |
| `continuation_version` | continuation correlation | continuation-latest pointer and versioned record | both | optional | operator correlation |
| `turn_id` | operational turn handle | active claim record; else validated sanitized telemetry | both | optional (`not_retained` when lost) | operator correlation |
| `turn_identity_status` | honest unavailability marker | projection (`"not_retained"`) | n/a | optional | no |
| `execution_kind` | turn shape | active claim record; retired audit records; telemetry corroboration | both | path-specific | no |
| `bound_agent_id` | executor correlation | active claim record; retired audit records where retained | both | optional | operator correlation |
| `proposal_id`, `delegation_decision_id` | delegation correlation | `task.delegation_proposal:{parent}:{proposal}` | immutable | path-specific | operator correlation |
| `completion_command_id` | completion correlation | `task.completion:{task}:{command}` | retired | path-specific | operator correlation |
| `outcome_id` | outcome correlation | `task.outcome:{task}` (`TerminalOutcome`) | retired | path-specific | operator correlation |
| `terminal_status` | canonical turn outcome | `task.outcome:{task}` (`TerminalOutcome.terminal_status`) | retired | path-specific | operator correlation |
| `failure_code`, `safe_summary` | bounded failure semantics | `task.outcome:{task}` under closed contract vocabularies | retired | path-specific | operator correlation |
| `recovery_decision_id` | recovery correlation | `task.recovery_decision:{task}:{id}` | retired | path-specific | operator correlation |
| `disposition`, `restored_status` | constrained recovery semantics | `task.recovery_decision:{task}:{id}` (`RecoveryDecisionRecord`) | retired | path-specific | operator correlation |
| `wave_id` | wave correlation | accepted/resolved wave records and versioned continuation state | active and retired/resolved | path-specific | operator correlation |
| routing selection identifiers | routing correlation | `task.routing:{task}` (identifiers only) | both | path-specific | operator correlation |

`TaskAssignment` is an authenticated claim-response contract, not a
durably persisted assignment record: it is never a table source. Active
assignment evidence comes from the active claim record
(`task.claim:{task}`); retired evidence comes from the durable
audit/lifecycle records named above. The `expired_` prefix is never
collapsed: `expired_assignment_id`, `expired_claim_id`, and
`expired_fencing_epoch` are provenance-preserving fields returned only
where their contracts genuinely use those names.

### Authoritative records read for validation but not automatically projected

The assembler inspects the following to verify consistency; their
payloads and non-allowlisted identifiers are never exposed merely
because they were read. Issue #34 barrier authority and Issue #35
aggregation authority are preserved: #36 consumes their resolved
state without reinterpreting it.

- Accepted and resolved wave records and barrier state (membership,
  barrier policy, resolution).
- Contribution bundles and aggregation inputs (membership order,
  per-child status and outcome binding; result text, sources, failure
  detail, and artifact references stay behind).
- Recovery-decision records beyond allowlisted correlation IDs
  (operator identity stays behind).
- Routing records beyond selection identifiers (rationale, provenance
  free text, and candidate dictionaries stay behind).
- Continuation records and context payloads beyond version, state,
  membership, and resolution (control fields and artifact references
  stay behind).
- Delegation proposal records beyond correlation IDs (proof digests
  and principal identities stay behind).
- Yield and expiry audit context beyond allowlisted correlation IDs
  (the constrained yield literal and expiry reason codes are inspected
  for audit consistency, not projected as response fields).

### Decision 12: v1 scope boundary

Initial Issue #36 implementation excludes:

- Prototype Console trace UI;
- Issue #37 presentation changes;
- prompts, outputs, contribution text, evidence, and sources;
- #34 barrier authority;
- #35 aggregation authority;
- heavy external APM or collector infrastructure;
- a new trace store;
- a root-wide index;
- arbitrary dependency/DAG tracing;
- v0.7 planning or replanning behavior;
- changes to existing anonymous read endpoints;
- deeper ancestry or multiple delegation waves.

The initial capability is a secure operator trace contract and API.

## Required invariants

- Tracing is observational only.
- Authoritative records always override operational telemetry.
- `agent.events` never proves task existence, lineage, completion,
  claim ownership, barrier resolution, or recovery.
- The trace never mutates lifecycle state.
- No new trace store or root-wide index is introduced.
- `assignment_id` is the durable retired-turn correlation handle.
- `turn_id` is never fabricated.
- `routing_decision_id` is never fabricated.
- Missing optional identifiers remain absent.
- No raw authenticated-principal identity is exposed, by semantics:
  enumerated spellings and aliases stay behind, with no substring
  matching.
- Secret proofs and proof digests are not exposed.
- `claim_id` is correlation data only: not authentication, proof,
  ownership, or fencing authority. `fencing_epoch` grants no authority
  when observed.
- Telemetry attaches to a turn only on exact `(task_id,
  assignment_id)` match; unmatchable telemetry stays unattached at
  task level and marks telemetry `partial`, never structural
  `unavailable`.
- Authoritative inconsistency fails closed.
- Operational telemetry loss is represented honestly; trace-level
  `not_recorded` maps to the existing `no_inference_recorded`
  projection outcome.
- `trace_reader` is a platform-wide operator capability in v1, distinct
  from execution, assignment, recovery, and cancellation authority,
  and never issued to ordinary worker or agent runtimes merely for
  being authenticated.
- Existing anonymous endpoints do not gain additional fields through
  this ADR; an authenticated `trace_reader` can still correlate trace
  output by `task_id` with existing endpoints, which reinforces the
  operator-only least-privilege posture.
- Issue #37 UI is not modified.
- Deeper collaboration policy is not implied by representational
  capability.

## Security, privacy, and availability

**Authentication versus authorization.** Bearer verification proves
which credential presented the request; it does not prove what the
presenter may observe. Bearer verification alone is therefore
insufficient: every authenticated principal — including ordinary worker
and agent runtimes — can present a valid Bearer credential. Trace
access additionally requires the narrow `trace_reader` authorization
(authorized-capability check on the verified `RuntimePrincipal`).

**Why assignment proof is inappropriate.** Assignment proofs bind one
executor to one task turn for mutation fencing. Operator tracing reads
across a whole root collaboration the reader never executed; demanding
per-turn proof would either deny legitimate operator reads or force
proof material into a read path, widening its exposure. Trace reading
takes no proof and grants no write.

**Why recovery/cancellation authority is not trace-read authority.**
`recovery_operator` and `wave_cancel_operator` authorize narrow,
named mutations (expiry recovery, wave cancellation). Overloading them
as read roles would grant trace visibility to mutation-authorized
principals that were never approved for broad observability, and would
couple future read-policy changes to mutation policy.

**Least privilege.** `trace_reader` authorizes exactly one read —
the bounded trace projection — and nothing else: no claim, no
proposal, no completion, no recovery disposition, no cancellation, no
anonymous-endpoint expansion.

**Response allowlisting and nested scanning.** The assembler emits
only allowlisted fields; before serialization it scans the assembled
response, including nested structures, for any denylisted field or
alias, and fails closed on a hit. Raw-principal exclusion is absolute
in v1 by semantics: no `runtime_principal_id`,
`operator_principal_id`, bare `principal_id`, `issued_to_principal_id`,
legacy expiry alias, credential or authentication subject, digest, or
alias crosses the boundary, derived or otherwise — with exact
known-field and alias enumeration, never broad substring matching.

**Operational identifier combination risk.** Individually, the
Decision-7 identifiers are non-sensitive correlation keys. Combined,
they describe who executed what, when, under which fence and command —
an operationally richer picture than any current anonymous projection.
That combination is why the trace is authenticated and
capability-gated, and why none of these fields may be added to
anonymous endpoints by this ADR.

**Bounded telemetry retention.** Operational telemetry is retained
only while it resides in the bounded stream and supporting stores.
The trace offers no guarantee of permanent completeness: `aged_out`
and `not_recorded` are normal, honest outcomes, not errors.

**Fail-closed authoritative behavior.** Corrupt, contradictory,
cross-root-mismatched, or impossible authoritative combinations fail
closed (structural status `unavailable`, no trace body that could be
mistaken for truth). Partial or aged-out telemetry never rescues and
never condemns an authoritative trace; it moves only the telemetry
completeness dimension.

**No extended durability promise.** The trace inherits exactly the
persistence and recovery semantics of the underlying Redis deployment
and configured persistence/recovery — the same bounded guarantee
ADR-0007 records for completion-command durability. This ADR does not
overstate the current Redis durability posture and promises no
guarantee against underlying Redis data loss beyond configured
persistence and recovery semantics.

## Implementation sequence

Prospective five-increment sequence (human-approved planning direction, not an acceptance of this ADR). Each increment carries a
bounded scope, expected layers, an independent review gate, a stopping
rule, and whether it is externally active. Keep documentation with the
relevant increment rather than creating a catch-all documentation
increment.

### Increment 1: contracts and authorization boundary (inert)

- Versioned trace projection contracts.
- Separate structural and telemetry completeness vocabularies, with
  the trace-level `not_recorded` to existing `no_inference_recorded`
  mapping defined.
- Complete source-of-truth table (one preferred source per response
  field, active versus retired) and complete response
  allowlist/denylist, including the semantic principal-field
  prohibition with exact known-field and alias enumeration.
- Explicit `trace_reader` capability contract (platform-wide operator
  capability in v1; never issued to ordinary runtimes).
- `assignment_id` durable-correlation rule.
- Optional `turn_id` and `not_retained` semantics, plus
  turn/assignment/absence semantics for paths with no real
  identifiers (including pre-assignment `claim_timed_out`).
- Deterministic telemetry join contract (exact `(task_id,
  assignment_id)` attachment; no turn-only or task-only joins; no
  silent drops).
- No route or behavior; inert.
- Expected layers: contracts package additions and unit tests only.
- Review gate: contract review against Decisions 5–9 and 11 and the
  source-of-truth and validation-only tables.
- Stopping rule: stop if any contract field lacks a single preferred
  source or if any denylisted field is reachable.
- Externally active: no.

### Increment 2: authoritative assembler (inert)

- Bounded root and child traversal (depth-1, single wave).
- Authoritative source map (Decision 2 and the source-of-truth
  table).
- Routing, delegation, assignment/audit, continuation, outcome,
  completion, expiry, recovery, and collaboration reads.
- Final authoritative revalidation (Decision 10): the exact bounded
  reread and revalidation set, ABA-aware durable-lifecycle
  validation, and cross-record fail-closed invariants.
- No `agent.events`; no route; inert.
- Expected layers: orchestrator application/query seam plus tests.
- Review gate: traversal-bound and fail-closed review, including
  cross-root, membership-disagreement, and fence-inconsistency cases,
  plus the ABA sequence and each cross-record invariant.
- Stopping rule: stop if any authoritative inconsistency is
  represented as anything other than fail-closed `unavailable`.
- Externally active: no.

### Increment 3: bounded telemetry attachment (inert)

- Assignment/turn-aware inference histories attached only under the
  accepted join contract.
- Fallback transitions.
- Duplicate and conflict handling.
- `complete` / `partial` / `aged_out` / `not_recorded` telemetry
  semantics (unmatchable telemetry stays unattached at task level as
  `partial`).
- Strict `AgentEvent.detail` exclusion and free-text exclusion.
- No route; inert.
- Expected layers: read-model attachment plus tests.
- Review gate: privacy review proving no denylisted field crosses
  from events, plus aged-out and replayed-telemetry cases.
- Stopping rule: stop if telemetry loss alters structural status or
  if any event detail reaches the projection.
- Externally active: no.

### Increment 4: authenticated operator endpoint (first active)

- One read route (`GET /api/tasks/{root_task_id}/trace`).
- Existing Bearer verification.
- `trace_reader` capability authorization.
- No assignment proof.
- Anonymous and wrong-capability rejection.
- Leakage and forbidden-field tests.
- No Prototype Console work.
- Expected layers: presentation route, authorization wiring, API
  tests.
- Review gate: authorization review (anonymous rejected,
  authenticated-without-capability rejected, recovery/cancellation
  capabilities rejected, `trace_reader` admitted) and leakage review.
- Stopping rule: stop if any principal without `trace_reader`
  receives trace data, or if any denylisted field is served.
- Externally active: yes — first externally active increment.

### Increment 5: adverse and real-infrastructure acceptance (test-only by default)

- Test-only by default.
- Real Redis and ACL validation.
- Stale and replayed telemetry.
- Aged-out telemetry.
- Recovery followed by reassignment.
- `claim_timed_out` before assignment.
- Residual/partial collaboration closure.
- Mixed-read mutation and final revalidation.
- Corrupt or contradictory authoritative records.
- Production changes only through separately reviewed correction if
  a defect is discovered.
- Expected layers: acceptance tests and deployment-validation notes.
- Review gate: adverse-evidence review of every case above.
- Stopping rule: stop and file a separately reviewed correction
  rather than widening this ADR if a defect requires production
  behavior change.
- Externally active: test-only by default.

## Consequences and tradeoffs

Benefits:

- Cross-agent diagnosis without a second authority system: one
  projection explains executor and lifecycle correlation across a
  root collaboration while all authority stays where it is.
- Explicit executor and lifecycle correlation via `assignment_id`,
  `claim_id`, `fencing_epoch`, `bound_agent_id`, and command/outcome
  identifiers that survive retirement.
- Bounded implementation: depth-1, single-wave traversal with no new
  store, no index, and no lifecycle writes.
- Privacy-preserving response: allowlisted correlation identifiers,
  hard-denylisted payloads and principals, capability-gated operator
  access.
- Honest operational completeness: structural and telemetry status
  stay separate, and aged-out telemetry never masquerades as
  authoritative inconsistency.
- Compatibility with current v0.6 depth and wave constraints; deeper
  policy must reassess traversal explicitly rather than inheriting it
  silently.

Costs and limitations:

- The trace requires multiple bounded reads plus final revalidation,
  so it costs more per call than a single-key lookup.
- Operator authentication and authorization are required; anonymous
  consumers and the Prototype Console gain nothing in v1.
- Old operational telemetry may be partial or aged out, and `turn_id`
  may be unavailable after assignment retirement.
- Runtime-principal correlation is absent in v1; only
  platform-associated `bound_agent_id` correlation is available.
- No anonymous Prototype Console visualization.
- No permanent observability guarantee beyond the lifetimes of the
  underlying records.
- Deeper future collaboration requires traversal/index reassessment.

## Alternatives considered

### A. Event-only reconstruction

Reconstruct the collaboration tree and terminal state from
`agent.events`. Rejected: events are bounded, best-effort, potentially
duplicated, and — per ADR-0005 and ADR-0012 — not authoritative for
lineage, lifecycle, completion, or aggregation. A trace built this way
would present operational evidence as structure.

### B. New durable trace record/store

Persist a dedicated trace document per root at execution time.
Rejected for the initial implementation: it creates another writer,
duplication, invalidation and ordering risks, privacy duplication (a
second copy of sensitive-adjacent identifiers), retention policy, and
potential authority drift, without a proven requirement. The
authoritative records already exist; a second store adds a second
truth candidate.

### C. Read-only projection over existing authoritative records plus bounded telemetry (selected)

Assemble the trace at read time from authoritative records, attaching
validated sanitized telemetry where available. Selected because it:

- preserves authority (authoritative records always override
  telemetry; events never prove structure);
- bounds mixed-read consistency through sequential reads plus final
  revalidation rather than a transaction;
- bounds traversal to depth-1 and a single wave with no index;
- represents telemetry loss honestly (`partial` / `aged_out` /
  `not_recorded`) instead of failing or fabricating;
- keeps operational cost to a bounded number of reads per trace;
- holds the privacy boundary through allowlisting, denylisting, and
  capability-gated access.

### D. Anonymous rich trace endpoint

Serve the same combined identifier surface anonymously. Rejected: the
combined assignment, claim, fence, executor, completion, and recovery
correlation surface is operationally richer than current anonymous
projections and enables execution-pattern inference that current
anonymous endpoints deliberately do not expose.

### E. Reuse recovery_operator or wave_cancel_operator

Authorize trace reads with the existing mutation capabilities.
Rejected: those capabilities authorize different narrow mutations
(expiry recovery, wave cancellation) and must not be overloaded as
general read roles; overloading couples read policy to mutation
policy and grants observability to principals approved only for
specific writes.

### F. Bearer-authenticated runtime principals without capability restriction

Admit any authenticated principal. Rejected: ordinary worker and agent
runtimes authenticate with valid Bearer credentials to do their own
turns; without a capability restriction they would gain rich
cross-task trace access merely by being authenticated.

### G. New trace_reader capability (selected)

A narrow operator read authorization, distinct from execution,
assignment, recovery, and cancellation authority. Selected as the
least-privilege gate that reuses existing Bearer verification and
`RuntimePrincipal` identity without overloading mutation roles.

### H. Principal alias strategies

Evaluated but not selected for v1:

- platform-minted opaque alias — needs a minting, binding, retention,
  and lifecycle story that does not exist;
- domain-separated non-reversible digest — still a stable cross-task
  correlator with unreviewed privacy properties;
- raw `runtime_principal_id` — exposes credential-adjacent identity
  directly;
- omission — selected for v1.

Omission is selected because no public-safe alias exists today, no
demonstrated operational need justifies minting one, and
`bound_agent_id` already provides useful executor correlation.

### I. Persist turn_id into additional durable records now

Alter authoritative lifecycle schemas (terminal outcomes, completion
and recovery records) to retain `turn_id` durably. Not selected, and
Issue #36 must not silently expand into lifecycle record mutation:
changing authoritative schemas solely for observability widens the
blast radius of an observability issue into exactly-once completion,
fencing, and recovery semantics. Trace v1 accepts honest
`not_retained` semantics. A future separately reviewed decision may
improve durable turn retention if evidence justifies it.

### J. Introduce routing_decision_id

Mint a durable routing identifier now for trace convenience. Not
selected absent a demonstrated requirement: there is exactly one
durable routing record per task today, traceable via `task_id`, and
no proven need exists for multiple durable routing decisions,
independent routing idempotency, or another concrete repository
requirement. Convenience alone does not mint identifiers.

## Deferred questions

Narrowly scoped; none weakens the decisions above:

- Whether future evidence justifies a public-safe opaque principal
  alias (after demonstrated operational need and explicit
  privacy/lifecycle review).
- Whether future evidence justifies durable `turn_id` retention in
  authoritative records (separately reviewed, never as silent scope
  expansion of Issue #36).
- Whether multiple durable routing decisions justify a
  `routing_decision_id`.
- Whether future deeper or multi-wave collaboration requires a root
  index or revised traversal.
- Whether a later separately reviewed UI (Issue #37 or successor)
  should present a redacted subset.
- What retention and access policy should govern operator traces
  beyond the lifetimes of the underlying records.
