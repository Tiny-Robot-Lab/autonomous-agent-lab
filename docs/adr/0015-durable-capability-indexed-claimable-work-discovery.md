# ADR 0015: Durable Capability-Indexed Claimable-Work Discovery

Status: Accepted
Date accepted: 2026-12-02
Related issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/277
Supersedes: N/A

## Context

Issue #276 demonstrated against the live Docker Compose deployment, real
ACL-enforced Redis, and AOF that authoritative work can remain durable while
ordinary runtime discovery is lost. The accepted test evidence covers:

- a root `pending` task, delegated `pending` child, and `resumable` parent
  whose sole task-ID-bearing `WakeUpHint` is consumed before claim;
- an authoritative claim commit whose response is lost, leaving a
  `claimed_unacknowledged` task beyond its delivery lease without ordinary
  recovery;
- `restore_claimable` returning work to `pending` or `resumable` without a
  replacement discovery signal; and
- pending and resumable work remaining undiscoverable after application and
  Redis/AOF restart.

The primary evidence is
[`tests/test_issue_276_live_compose_reliability_gaps.py`](../../tests/test_issue_276_live_compose_reliability_gaps.py).
Its bounded observations use eligible, live runtimes, queue and authoritative
state checks, and claim-request observation. The accepted review caveats remain:
heartbeat advancement is indirect evidence of BLPOP progress; Scenario F has a
bounded cross-task observation gap and lighter pre-kill instrumentation for its
resumable leg than Scenario C; and timing margins may be load-sensitive. These
caveats qualify the evidence and do not change the architecture decision.

The central finding is:

> Preserving or restoring authoritative claimability is not the same as
> restoring discoverability.

ADR-0007 already establishes authenticated pull-claim, says hints are
non-authoritative, and allows runtimes to poll for work without a hint. This
ADR does not introduce capability pull as an unrelated new model. It makes the
reliability invariant explicit and governs the durable, bounded discovery
mechanism needed to realize ADR-0007's intent. Current production code exposes
task-ID claim and depends on a runtime first learning the ID through a delivery
queue; Issue #276 demonstrates the resulting gap.

This decision extends, and does not rewrite, Accepted ADRs:
[ADR-0006](0006-platform-governed-task-lineage-and-bounded-delegation-authority.md)
governs lineage and delegation authority;
[ADR-0007](0007-durable-task-continuations-and-platform-governed-asynchronous-resumption.md)
governs task-owned continuation, authenticated claims, fencing, hints, and
recovery;
[ADR-0008](0008-local-compose-redis-acl-enforcement-and-ephemeral-credential-bootstrap.md)
and
[ADR-0009](0009-disabled-default-user-write-only-aof-replay-authority.md)
govern Redis least privilege and AOF replay authority;
[ADR-0011](0011-bounded-multi-child-delegation-waves-and-authoritative-barrier-resolution.md)
governs multi-child barriers and recovery eligibility;
[ADR-0012](0012-authoritative-multi-child-specialist-result-aggregation.md)
governs authoritative result aggregation; and
[ADR-0013](0013-observational-cross-agent-execution-trace-projection.md)
and
[ADR-0014](0014-bounded-authoritative-audit-discovery-for-observational-tracing.md)
govern observational tracing and bounded audit discovery. In particular,
`agent.events` remains observational; it is not lifecycle state, a work index,
or an outbox.

## Decision

### 1. Authority and reliability invariants

Durable task lifecycle, claim, continuation, and fence records remain
authoritative. The Orchestrator remains the authority that selects and grants
work. The architecture distinguishes three bounded durable reachability or
recovery dimensions without conflating them with lifecycle state or with one
another:

- ordinary claimable-work membership for `pending` and `resumable` tasks;
- durable dispatch intent for accepted `pending_dispatch` work; and
- delivery-expiry tracking for `claimed_unacknowledged` assignments.

These records do not establish task state, capability, assignment, ownership,
continuation validity, or permission to execute. The first is a derived
candidate index; the latter two make non-claimable work discoverable to the
bounded recovery path appropriate to its state.

The architecture must preserve these invariants:

1. **Discoverable claimability.** Claimable work remains durably discoverable
   by an eligible authenticated runtime without that runtime already knowing
   the task ID. Liveness assumes Redis retains the relevant authoritative
   records and an eligible runtime eventually makes bounded discovery
   requests. Discovery does not promise progress while no eligible runtime is
   available.
2. **Hints are optional.** A `WakeUpHint` may reduce discovery latency, but it
   is never the sole surviving representation that executable work exists.
   Lost, duplicated, or stale hints do not lose or duplicate authoritative
   execution.
3. **Bidirectional atomic membership.** Every authoritative transition into
   ordinary claimability establishes membership in the same atomic boundary;
   every transition out removes or invalidates it in that boundary. This
   applies to root and delegated `pending` work, `resumable` continuations,
   authorized recovery to either status, both capability-level and existing
   task-ID claims, completion or failure, child claim timeout, entry to
   `recovery_required`, and any current cancellation, termination, or
   wave/barrier transition that removes eligibility (including residual
   children becoming `ended / barrier_resolved`). It applies to both the
   existing single-child path and the ADR-0011 multi-child/wave path. If one
   bounded wave operation creates or invalidates multiple children,
   membership must reflect those outcomes within that operation's
   authoritative atomic boundary.
4. **Separate reachability records.** Durable `pending_dispatch` intent is
   established with durable acceptance and cleared or advanced atomically
   when work leaves that state. Delivery-expiry tracking is established with
   an unacknowledged claim and cleared or advanced atomically when delivery is
   acknowledged, superseded, expires, or otherwise exits
   `claimed_unacknowledged`, including cancellation or termination where
   applicable. Neither record is ordinary claimable membership or lifecycle
   authority.
5. **Revalidate before authority.** Discovery membership is not authority.
   Before granting work, the authoritative claim operation revalidates the
   applicable lifecycle status, required capability, derived execution kind,
   continuation state and version, active wave/barrier constraints, existing
   claim, and fencing rules. Selection and claim are atomic with respect to
   competing claimants.
6. **Keep delivery and execution recovery distinct.** An expired
   `claimed_unacknowledged` delivery may return to its prior claimable status
   and must regain discovery membership. An expired acknowledged execution
   remains governed by `recovery_required` and the existing explicit recovery
   policy; discovery does not authorize an automatic retry.
7. **Monotonic authority.** Delivery expiry never resets or reuses a fencing
   epoch. Replacement authority advances the task's existing fence; expired
   assignment authority is never resurrected. Late acknowledgement,
   completion, replay, or other authority-changing activity must be checked
   against current authoritative claim and fence state and fail closed when
   stale or superseded.
8. **Pull replay is bounded and assignment-bound.** A capability-level pull
   request has a stable identity scoped to its authenticated principal and
   requested capability. Its committed assignment is bound to that identity
   in the same authoritative atomic boundary as the claim. A retry may replay
   only that same still-authoritative assignment; an expired, superseded, or
   otherwise no-longer-authoritative request fails closed and cannot be
   rebound to different work.

### 2. Durable capability-indexed membership and capability pull

The Orchestrator maintains durable, capability-indexed membership for
ordinary claimable work: `pending` and `resumable`. The membership contains
only bounded metadata needed to select a candidate. It is not a second
lifecycle authority, an assignment record, proof of ownership, or telemetry.
`pending_dispatch` and `claimed_unacknowledged` work use their separate
bounded intent and delivery-expiry tracking described below; neither is
returned as an ordinary claimable candidate.

An eligible authenticated runtime requests ordinary work for a capability it
is authorized to use. The runtime does not filter this request by
`execution_kind`. The Orchestrator performs bounded deterministic selection,
derives execution kind from the selected task's authoritative lifecycle and
lineage, and revalidates the applicable continuation and wave/barrier
semantics before atomically claiming it. For example, root `pending` work is
an `initial` execution, delegated-child `pending` work is a `delegated_child`
execution, and `resumable` root work is a `resumed_continuation` execution.
Caller-supplied execution kind is not authority for ordinary capability
discovery. No `(capability, execution_kind)` index partition is required by
this decision.

The successful claim advances the task's fence under existing claim rules,
records the assignment and bounded request-idempotency state, removes ordinary
claimable membership, and establishes delivery-expiry tracking when the
delivery is unacknowledged, all in the same authoritative atomic boundary.
The existing task-ID claim remains semantically distinct; this ADR does not
change its existing semantics beyond the bidirectional candidate-membership
and delivery-expiry tracking invariants above. Its exact route and payload
are implementation details.

Runtimes do not need arbitrary `task.*` Redis read access. They interact with
the authenticated Orchestrator boundary; only that authority reads candidate
membership and performs the claim. The membership itself cannot grant
execution authority, and a stale entry cannot bypass authoritative checks.

Candidate selection must be deterministic and bounded, with an explicit
fairness policy that prevents eligible work from being indefinitely
starved across legitimate classes such as initial, delegated-child, resumed,
and restored work. Repeated expiry and re-entry of one problematic task must
not permanently monopolize selection ahead of healthy work. Empty-work
responses and polling must be bounded. The exact ordering or fairness
algorithm, Redis data type, key names, polling interval, and public route are
left to implementation issues, provided they preserve these requirements and
do not use global `KEYS` or `SCAN`.

When selection encounters a stale candidate, authoritative lifecycle state
wins: the candidate cannot grant execution and must be removed or invalidated
within a bounded pruning/repair budget. Confirmed-stale entries must not
poison bounded deterministic selection indefinitely.

### 3. Wake-up hints

`WakeUpHint` remains a non-authoritative latency optimization: it means
“look now,” not “this is the only surviving knowledge that work exists.”
Ordinary production runtime discovery, whether initiated by a hint or
polling, uses the same capability-level pull/claim operation. A hint does not
direct the runtime to bypass discovery by claiming the hinted task ID as the
normal happy path. Hints remain optional, non-authoritative, safe to lose,
duplicate, or reorder, and potentially stale; a stale or duplicate hint may
trigger an unnecessary bounded capability discovery request but grants no
ownership and proves no lifecycle state. Explicit task-ID claim use cases
remain distinct where separately justified.

### 4. Root acceptance and dispatch

A durably accepted root task must not be stranded if the Orchestrator crashes
between durable registration and ordinary dispatch. For any durably accepted
work placed in `pending_dispatch`, including root work, durable intent must
be established in the same authoritative atomic boundary as acceptance. It
is not ordinary claimability and must not be returned as an executable
candidate before the authoritative transition to `pending`. Moving out of
`pending_dispatch` atomically clears or advances the intent as appropriate;
transition to ordinary `pending`, establishment of claimable-work membership,
and any accompanying hint are committed together.

The platform must provide bounded, idempotent, production-wired dispatch
recovery during normal operation where necessary. Startup reconciliation may
be one trigger, but restart cannot be the sole liveness mechanism when a
live-process failure can strand accepted work. A separate background service
is not required.

`dispatch_failed` must not be treated as successful dispatch or silently
discarded. A dispatch failure remains explicit and observable, with bounded
retry only where policy permits. Exhausted or non-retryable failure must
remain visibly dispositioned for explicit handling; this ADR does not require
an unlimited retry loop or make every intermediate state claimable.

### 5. Delivery-lease recovery and acknowledged execution recovery

The platform must provide bounded, production-wired handling for expired
`claimed_unacknowledged` deliveries. The absolute delivery deadline and
bounded tracking of due unacknowledged delivery must be durable. The tracking
is established atomically with the claim and cleared or advanced atomically
when the claim is acknowledged, superseded, expires, or otherwise exits
`claimed_unacknowledged`, including cancellation or termination where
applicable. Handling may be integrated with ordinary capability
discovery/claim or a closely related bounded authoritative operation; a
separate background service is not required.

Expiry handling revalidates the current claim and fence, invalidates the old
delivery authority, restores the prior `pending` or `resumable` status and
ordinary discovery membership atomically, and clears the delivery-expiry
tracking. It must never reset or reuse the fencing epoch; any replacement
claim advances the existing task fence. Old assignment authority cannot be
resurrected. Late acknowledgement, completion, replay, or any other
authority-changing operation from the expired or superseded assignment fails
closed against current authoritative claim/fence state.

Capability-pull idempotency is distinct from task-ID claim replay. At the
same atomic boundary that commits a capability-level assignment, the
Orchestrator binds the bounded request identity `(principal, capability,
request_id)` to that assignment. If the HTTP response is lost, a retry with
that identity while the same `claimed_unacknowledged` assignment and its
delivery lease remain authoritative returns that same assignment without
claiming different work or advancing the fence again. Once the delivery
lease expires, the claim is superseded, or the assignment otherwise ceases
to be authoritative, replay fails closed: it neither resurrects the old
assignment nor reuses the request identity to claim another task. The
identity/replay state must remain bounded and preserve this no-rebinding
invariant. Its retention must outlive the delivery lease and the bounded
client retry window sufficiently to prevent rebinding. It must not simply
disappear immediately upon acknowledgement, expiry, or supersession if doing
so would permit delayed reuse of the same request identity. Clients use fresh
request identities for distinct pull attempts. The exact retention mechanism
is an implementation decision; no concrete TTL is prescribed.

An inline expired-claim path that only works when a caller already knows the
task ID is not sufficient. Expiry timestamps alone do not perform recovery.
Acknowledged execution expiry remains distinct: it transitions through the
existing `recovery_required` and explicit recovery-policy path. If that
recovery authorizes `restore_claimable`, the restored membership is part of
the same authoritative transition; it does not restore an expired delivery
lease or authorize stale assignment activity.

### 6. Reconciliation and migration

Normal lifecycle transitions maintain membership atomically; reconciliation
is secondary repair, not the normal discovery architecture or a substitute
for atomic writes. The two index error directions have different
consequences:

- **Stale/false-positive membership:** the index contains a candidate but
  authoritative state says it is not claimable. Authoritative state wins;
  claim fails closed and the stale entry is removed or invalidated within a
  bounded pruning/repair budget.
- **Missing/false-negative membership:** authoritative state says the task is
  claimable but membership is absent. Unsafe execution does not occur, but
  the index alone cannot discover the omission and ordinary discovery
  liveness is broken.

Therefore normal correctness relies primarily on atomic lifecycle/membership
maintenance. Repair of missing membership requires an independent bounded
authoritative source, explicitly known task IDs, or a controlled migration or
cutover; no global `KEYS` or `SCAN` is permitted. Any future bounded
authoritative backfill is optional and may be introduced only if later
operational needs justify it.

For the current v0.6.0 activation, use a controlled drain and verified
clean-state cutover rather than a generalized legacy scanning/backfill
subsystem. Before hintless capability pull is activated, membership-writing
transitions must already be live; relevant pre-index `pending` and
`resumable` work, `pending_dispatch` intent, and due unacknowledged claims
must be demonstrably drained, explicitly accounted for, or the controlled
environment must be clean; and activation must verify that no relevant
legacy claimable task is silently invisible. This strategy does not use
`KEYS` or `SCAN` and does not rely on best-effort repair for correctness.

### 7. Idempotency, duplicates, and concurrency

Discovery may be duplicated; authority may not. Duplicate hints and repeated
capability pulls are safe. Multiple eligible runtimes may discover or contend
for the same potential work, but the authoritative atomic claim/fence
transition selects at most one valid assignment. For capability pull, a
bounded identity equivalent in semantics to `(principal, capability,
request_id)` is bound atomically to the committed assignment. While that
assignment remains the same valid unacknowledged delivery, retry replays it;
after expiry, supersession, acknowledgement, or other loss of authority,
retry fails closed and cannot claim different work under the same identity.
This is necessary because the runtime may have received no task ID when the
response was lost. Existing task-ID claim and its replay semantics remain a
distinct operation.

Stale candidate entries must not authorize work and must be removed or
invalidated under an explicit bounded policy so confirmed-stale entries do
not poison selection indefinitely. Repeated reconciliation or replay must
not duplicate logical membership, assignments, task transitions, or
completion outcomes. Fairness must cover legitimate work classes and prevent
repeated expiry/re-entry of problematic work from indefinitely starving
healthy work. Existing completion-command semantics remain in force; this
ADR does not expand completion retry policy.

### 8. Security, Redis, and persistence

The Orchestrator alone governs candidate discovery and lifecycle membership.
Runtime Redis principals receive no broad `task.*` reads, arbitrary task-state
access, or scripting authority. Discovery-membership, dispatch-intent,
delivery-expiry, and capability-pull request-idempotency records are minimized
to bounded metadata needed for their purpose; they contain no prompts, task
results, credentials, or unrelated secret-bearing material. Request-
idempotency records may bind a request identity to authoritative assignment
state, but must not create independent cached copies of assignment proofs
outside that state. These records are not written to `agent.events`.

New discovery-membership, dispatch-intent, delivery-expiry, or capability-pull
request-idempotency records and writes must be included in the applicable
Redis ACL inventory, Lua-key inventory, AOF/replay validation, integrity/health
validation, and live Redis testing. Changes must preserve the existing
single-node atomicity assumptions unless a separate ADR authorizes another
topology. No global `KEYS` or `SCAN` is permitted.

Before #281 activates capability pull and recovery, the #279/#280 acceptance
gates must cover ADR-0008 ACL updates for introduced key families,
ADR-0009 AOF/replay inventory updates for introduced writes, deterministic
and validated Lua inputs where required, persisted absolute deadlines for
delivery-lease recovery, and live Redis/AOF validation. These are downstream
implementation acceptance criteria, not implementation work in this ADR.

### 9. Failure behavior

The architecture must provide the following outcomes without making hints
authoritative:

- A crash before initial dispatch leaves durable accepted root intent
  recoverable during normal operation, without making `pending_dispatch`
  claimable; recovery is bounded, idempotent, and production-wired.
- Losing, duplicating, reordering, or staling a root, delegated-child, or
  resumed-parent hint does not change ordinary discovery: the runtime uses
  capability-level pull/claim.
- A capability-pull response lost after commit replays only the same still
  authoritative unacknowledged assignment for the same request identity.
  Expired or superseded replay fails closed and cannot claim other work.
- Acknowledgement ambiguity is resolved from authoritative claim state.
  Expired unacknowledged deliveries regain discovery eligibility and clear
  delivery tracking atomically; an acknowledged worker crash follows explicit
  execution recovery.
- Late acknowledgement, completion, replay, and other authority-changing
  activity from an expired or superseded assignment fails closed; fences
  remain monotonic.
- `restore_claimable` to either `pending` or `resumable` restores membership
  atomically.
- Wave timeout, cancellation, abort, and other barrier outcomes keep
  membership consistent for every affected pending child and resumable
  parent.
- Orchestrator, runtime, and Redis/AOF restarts do not make durable eligible
  work depend on a runtime’s local task ID or assignment state.
- Duplicate discovery, concurrent claimants, stale runtimes/fences, and
  repeated repair remain safe through authoritative revalidation,
  idempotency, and atomic claim.
- False-positive membership is boundedly pruned; false-negative membership
  is prevented by atomic maintenance and addressed at activation through the
  controlled drain/verified clean-state cutover, not a global scan.

## Alternatives considered

### A. Durable dispatch/outbox

A durable outbox can preserve dispatch intent across a crash before
publication and remains one possible implementation of the separately
required `pending_dispatch` intent. A publish-once outbox is insufficient if
“delivered” means only that a hint was enqueued: the hint may be destructively
consumed before claim. A retained-until-claim outbox is viable, but requires
bounded capability enumeration, relay lifecycle, idempotent publication,
and atomic claim/removal. It overlaps substantially with durable claimable
membership and is not selected as an additional required abstraction.

### B. Reconciliation-only

Startup-only reconciliation does not repair a hint consumed after startup
and cannot be the sole liveness trigger for a live-process `pending_dispatch`
failure. Operator-only repair does not provide ordinary runtime discovery.
A general reconciler also needs a bounded source from which it can enumerate
candidate work. Reconciliation remains secondary repair; for v0.6.0
activation, the selected migration strategy is controlled drain and verified
clean-state cutover, not generalized scanning or backfill.

### C. Recoverable queue semantics, including Redis Streams

Recoverable delivery semantics can improve the consumed-but-unacknowledged
queue boundary and are a credible alternative for transport recovery. By
themselves, they do not restore delivery after `restore_claimable`, define
lifecycle authority, resolve a claim committed with a lost response, preserve
fencing, or determine acknowledged execution recovery. A recoverable queue
could be considered later if evidence justifies its additional delivery
semantics; it is not required to establish this invariant.

### D. Task-ID claim plus hints only

This preserves the current claim operation but leaves runtimes unable to
discover work after the only task-ID-bearing hint is lost or consumed.
Issue #276 demonstrates that failure. It does not satisfy the reliability
invariant.

### E. External workflow or messaging platform

An external workflow engine or broker could provide related persistence and
delivery features, but introducing one would add infrastructure and
operational concepts disproportionate to this learning project. The required
bounded discovery and authoritative claim invariant can be established within
the existing Redis/Orchestrator architecture. This is a project-fit decision,
not a claim that external platforms are deficient.

## Consequences and tradeoffs

Benefits:

- Claimable work no longer depends on the survival of one ephemeral hint.
- Ordinary runtimes can rediscover eligible work without knowing its task ID.
- Recovery that restores claimability also restores discoverability.
- Deterministic platform state, authenticated claims, and fencing continue to
  govern execution.
- Hints remain a cheap latency optimization, and runtime Redis authority
  remains centralized at the Orchestrator.

Costs and limitations:

- The platform gains distinct bounded ordinary membership, `pending_dispatch`
  intent, and unacknowledged delivery-expiry tracking; none replaces lifecycle
  authority.
- Lifecycle transitions require additional atomic Lua/transaction updates and
  consistency tests.
- Capability-level pull needs a bounded API contract, candidate ordering,
  fairness, and empty-work/polling behavior.
- Capability-pull response replay needs bounded request-idempotency state
  bound to one still-authoritative assignment.
- Expired delivery leases need persisted absolute deadlines and bounded
  production recovery while preserving fencing.
- Existing state requires the approved controlled drain/verified clean-state
  cutover before activation; a generalized backfill subsystem is not required.
- ACL, AOF replay, health/integrity, and live Redis test surfaces grow.
- Derived membership can become stale through corruption or incomplete
  migration; bounded detection and repair policy must be explicit.
- Acknowledged execution expiry remains an explicit recovery decision and is
  not automatically retried by this ADR.

## Implementation boundaries

This ADR governs architecture only. Implementation remains gated on explicit
human acceptance.

- **#278** remains the separate bounded completion-retry increment.
- **#279** may add inert/versioned membership contracts and index foundation.
- **#280** may integrate membership atomically across lifecycle transitions,
  including both entry and exit membership changes for single-child and
  multi-child/wave paths, root dispatch intent, delivery-expiry tracking, and
  recovery.
- **#281** may activate capability pull and production-wired
  `pending_dispatch` and delivery-lease recovery, using bounded
  assignment-bound pull idempotency and platform-derived execution kind.
- **#282** remains final adverse acceptance.

The sequence is unchanged. This record is accepted architecture; acceptance
authorizes the architecture only, and no implementation issue may treat it as
acceptance of that issue's implementation.

Before #281 activation, #279/#280 acceptance must demonstrate that the
introduced Redis key families and writes are covered by the applicable
ADR-0008 ACL and ADR-0009 replay inventories, Lua inputs and persisted
absolute deadlines preserve the required invariants, and real Redis/AOF
validation passes. The controlled drain/verified clean-state cutover must
also demonstrate that no relevant pre-index work is silently invisible.

## Non-goals

- Replacing Redis or adopting an external workflow engine or broker.
- Making `agent.events` authoritative or making `WakeUpHint` authoritative.
- Giving runtimes arbitrary task-state access or permitting global scans.
- Automatically retrying acknowledged execution without explicit recovery.
- Redesigning delegation, continuation, or wave/barrier semantics.
- Fixing the separate `resolve-expired-claim` response naming mismatch, which
  exposes a replay boolean as `restored_status` while the authoritative record
  carries `pending` or `resumable`.
- Solving #278 completion retry in this ADR.

## Plain-language explanation

Today, the system can know durable work exists but lose the only hint that
tells a runtime which task to ask for. The durable system must keep a bounded
way to find work that may be claimed. A hint can make a runtime look sooner;
losing the hint cannot make the work disappear.
