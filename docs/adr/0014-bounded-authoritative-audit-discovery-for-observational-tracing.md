# ADR 0014: Bounded Authoritative Audit Discovery for Observational Tracing

Status: Accepted
Date accepted: 2026-11-30
Related issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/36
Supersedes: N/A

## Review status

**Accepted** — final human acceptance was granted by the human
maintainer (Tom Halsan) on 2026-11-30. Implementation must follow
this accepted ADR and remains separately gated; acceptance authorizes
the architecture, not an implementation. The prerequisite foundation
and Issue #36 Increment 2 are not implemented or accepted by this
record, and no implementation is authorized beyond what this accepted
ADR permits.

- Issue #36 Increment 2 repository reconnaissance stopped before
  implementation because required recovery and cancellation audit records were
  not discoverable through bounded authoritative reads.
- Independent read-only validation partially confirmed the blocker and found
  the bounded delegation grant-to-yield-to-proposal discovery chain.
- Fusion Standard independently evaluated the architecture alternatives.
- Muse XHigh validated the alternatives against the live repository and
  drafted Proposed ADR-0014.
- The initial Gemini Neon High attempt returned INSUFFICIENT REPOSITORY
  EVIDENCE because the GitHub import exposed only the repository manifest.
- A self-contained repository-evidence bundle was created with exact source
  excerpts.
- Gemini Neon High then returned REVISE BEFORE ACCEPTANCE.
- Muse XHigh validated the material findings against the live repository and
  applied one consolidated revision.
- A fresh-chat Gemini Neon High confirmation review returned
  READY FOR HUMAN ACCEPTANCE WITH NON-BLOCKING EDITS and confirmed closure of
  B-2 through B-5, HP-1 through HP-7, and NB-1 through NB-4.
- Muse High applied the four final localized editorial corrections.
- Tom Halsan granted final human acceptance on 2026-11-30.
- Fusion, Muse, and Gemini provided advisory analysis only. Human acceptance is
  authoritative.

This record supplements
[ADR-0013](0013-observational-cross-agent-execution-trace-projection.md)
with prerequisite audit-discovery and pure-read obligations; it extends
ADR-0013 Decision 10's reread evidence and inserts a separately accepted
foundation before ADR-0013 Increment 2. It adds narrowly governed
persistence/keyspace obligations to writer paths otherwise governed by
[ADR-0007](0007-durable-task-continuations-and-platform-governed-asynchronous-resumption.md)
and
[ADR-0011](0011-bounded-multi-child-delegation-waves-and-authoritative-barrier-resolution.md),
and must comply with
[ADR-0008](0008-local-compose-redis-acl-enforcement-and-ephemeral-credential-bootstrap.md)
ACL/Lua-key rules and
[ADR-0009](0009-disabled-default-user-write-only-aof-replay-authority.md)
disabled-default write-only AOF replay authority.
It does not supersede, amend, reopen, or weaken ADR-0013, ADR-0006, ADR-0007,
ADR-0008, ADR-0009, or ADR-0011, and it makes no broad claim to supersede or
amend unrelated lifecycle decisions. Where this record restates a governing
decision, the governing ADR remains the authority. No accepted ADR history is
rewritten by this record.

## Context

Issue #36 Increment 2 (authoritative assembler, inert) is blocked. ADR-0013
requires exact discovery and final reread of authoritative lifecycle records
(Decision 10), but the live repository's bounded reads cannot discover two
decision classes without unbounded or event-based fallbacks:

1. **Recovery decisions.** A `RecoveryDecisionRecord` is persisted per
   decision ID at `task.recovery_decision:{task}:{id}` and read back only by
   exact ID (`get_recovery_decision`). No enumeration seam exists: no set,
   index, pointer, or list of successful recovery decision IDs per task.
2. **Wave-cancellation decisions.** A `WaveCancellationRecord` is persisted
   per decision ID at `task.delegation_wave_cancellation:{parent}:{id}` and
   read back only by exact ID (`get_wave_cancellation_record`). The immutable
   `ResolvedDelegationWave` carries no linkage to the cancellation decision
   that produced a `CANCELLED` resolution.

Two independent read-only repository investigations agreed on this blocker.
The Fusion Standard recommendation was then validated premise-by-premise
against the live repository on branch
`feat/issue-36-increment-2-authoritative-assembler`. The recommended
direction is repository-supported with corrections: SET rather than LIST for
recovery-decision discovery; lazy atomic creation on the first successful
recovery rather than empty initialization at task creation; a deterministic
cancellation-reference key rather than changing `ResolvedDelegationWave`; no
invented numeric recovery-read ceiling; pure authoritative read seams on the
existing store ports; delegation discovery through the bounded
grant/yield/proposal chain; and a prerequisite foundation acceptance gate
before the assembler resumes. Where Fusion and the repository disagree, the
repository wins, and each correction is justified below on repository
evidence.

### Verified repository facts

All paths are relative to the repository root. Keyspace spellings are the
exact spellings used by `RedisGateway` in
`services/orchestrator/src/orchestrator/infrastructure/redis_adapter.py`.

**Recovery cardinality and history.** Nothing bounds the number of successful
expiry/recovery cycles per task. `RESOLVE_EXPIRED_CLAIM_LUA` and
`RESOLVE_WAVE_CHILD_EXPIRED_CLAIM_LUA` persist one `RecoveryDecisionRecord`
per successful decision at `task.recovery_decision:{task}:{id}` (contract in
`packages/contracts/src/agent_contracts/recovery.py`) and restore the task
to its prior claimable status, after which the task is claimable again and
may expire and recover again. Each cycle creates a distinct immutable
decision record. The ordinary `RESOLVE_EXPIRED_CLAIM_LUA` path checks the
decision key early; the wave-child recovery path first validates its
applicable key types, lineage, membership, continuation, wave, parent-status,
and expiry evidence, then checks the decision key. Both preserve the required
zero-write replay/conflict boundary before Phase 2: the same decision ID with
the same semantic fingerprint replays idempotently, while the same decision ID
with a different fingerprint is a `DECISION_CONFLICT` fail-closed. `TRANSITION_EXPIRED_CLAIM_LUA` (and its
wave-child counterpart) persist the single-key `ClaimExpiryRecord` at
`task.claim_expiry:{task}` (contract in
`packages/contracts/src/agent_contracts/claim_expiry.py`) with an
unconditional `SET`, so the expiry record is overwritten every cycle and
retains only the latest cycle. No lifecycle policy, contract constant, or Lua
guard bounds recovery count: `ALLOWED_RECOVERY_DISPOSITIONS` contains only
`restore_claimable`, and no `MAX_*RECOVERY*` constant exists in contracts,
application, infrastructure, or tests. The durable fence is deliberately not
incremented by transition or resolution (both scripts carry an explicit
comment citing the approved decision); the next pull-claim establishes the
next fencing epoch.

**Delegation and yield chain (v1 and multi-child waves).** Delegation
acceptance commits, in one atomic Lua boundary, the proposal record
(`task.delegation_proposal:{parent}:{proposal}` for v1,
`task.delegation_wave_proposal:{parent}:{proposal}` for waves; contracts in
`packages/contracts/src/agent_contracts/delegation_proposal.py` and
`delegation_wave.py`), the yield record
(`task.assignment_yield:{parent}:{assignment_id}` for both the v1
`AssignmentYieldRecord` and the wave `WaveYieldRecord`), the child task
records, the parent continuation, and membership in three SETs:
`task.consumed_waves:{parent}` (member `'1'`),
`task.consumed_grants:{parent}` (member `grant_id`), and
`task.delegation_decisions:{parent}` (member `delegation_decision_id`).
Replay of the same accepted proposal returns the same child without
mutation; a conflicting replay fails closed (`PROPOSAL_CONFLICT`,
`YIELD_ALREADY_EXISTS`, `GRANT_ALREADY_CONSUMED`, `WAVE_ALREADY_CONSUMED`).
The grant record at `task.authority_grant:{root}:{grant_id}` (contracts in
`packages/contracts/src/agent_contracts/delegation_grant.py`) binds
`issued_to_assignment_id`. The proposal record binds `assignment_id`,
`delegation_grant_id`, `delegation_decision_id`, and the child task. The
yield record binds `assignment_id`, `proposal_id`,
`delegation_decision_id`, and the child (v1 `child_task_id`, wave
`required_child_task_ids`). No `SCAN` or `KEYS` is used anywhere in the
adapter; all reads are exact keys or `SMEMBERS` of a known per-task set (the
`get_children` precedent on `task.children:{parent}`).

**Verified read gaps.** There is no port or adapter read for: the v1
`AssignmentYieldRecord` by `(parent_task_id, assignment_id)` (only
`get_wave_yield` exists, and it parses as `WaveYieldRecord`, which rejects
v1 payloads, so v1 yields are currently unreadable through any port); complete
bounded set-enumeration reads (`SMEMBERS`) for
`task.consumed_grants:{parent}`, `task.delegation_decisions:{parent}`, and
`task.consumed_waves:{parent}`; recovery-decision
enumeration; cancellation-decision discovery from a resolved wave; a pure
lifecycle status (`get_status` in `redis_adapter.py` materializes pending
claim timeouts and acknowledged execution-claim expiry as a side effect, so
it is not a pure read); a typed routing read without `agent.events` fallback
(`StateReader.routing_decision` falls back to scanning `agent.events` when
the `task.routing:{task}` key is absent, which ADR-0013 forbids the assembler
from relying on); or an optional fence read (`get_fencing_epoch` returns `0`
for both a missing key and a legitimate pre-claim `'0'` fence, because child
fences are initialized to `'0'` at acceptance).

**Cancellation cardinality and shape.** At most one delegation wave exists
per parent (`MAX_WAVE_COUNT = 1` in
`packages/contracts/src/agent_contracts/delegation_wave.py`, enforced by the
`task.consumed_waves:{parent}` member `'1'` and `WAVE_ALREADY_CONSUMED`).
Cancellation has same-ID idempotent replay and alternate-ID conflict
(`CANCELLATION_CONFLICT` in `CANCEL_DELEGATION_WAVE_LUA`), and at most one
authoritative resolution wins (`WAVE_ALREADY_RESOLVED`, ADR-0011
first-resolution-wins). `ResolvedDelegationWave` versions 1 and 2 use
exact-version equality and reject unknown fields on deserialization, and
version 1 explicitly forbids version-2 fields. All four resolution kinds
(`SATISFIED`, `UNSATISFIABLE`, `TIMED_OUT`, `CANCELLED`) are constructed
inside Lua scripts (completion/barrier paths, deadline evaluation,
cancellation), not through a single Python constructor.

**ACL and persistence posture.** `infrastructure/redis/users.acl.template`
grants the orchestrator user `+sadd/+smembers/+sismember/+scard` (set reads
and writes), `+get/+set/+exists/+type`, `+rpush` (restricted to hint and task
queue keys), and `+eval`, over explicit `task.*` key patterns; no list-read
commands (`lrange`, `llen`, `lindex`) are granted to any user. Agent users
are restricted to queue/event commands and cannot read or write authoritative
task state. `compose.yaml` pins Redis 7.4.12-alpine with `appendonly yes` on
a named volume. Contracts are versioned with fail-closed deserialization;
no data-migration tooling was found in the repository. AOF rewrite and
retention tuning, hosted-environment behavior, rolling-upgrade sequencing,
and reseed tooling were not verified and are treated as unknown in this
record.

## Decision

Issue #36 builds a strictly observational, read-only trace projection
(ADR-0013). This ADR authorizes only the missing discovery metadata and pure
reads that ADR-0013's exact-reread rule presupposes, so that a future
assembler can discover every recovery decision, every cancellation decision,
and every delegation link through bounded authoritative reads.

### 1. Authority boundary

Lifecycle and audit records remain the sole authority. The recovery index,
the cancellation reference, and the membership reads introduced here are
non-authoritative discovery metadata: they locate candidate records but
never decide task state, lineage, completion, recovery, barrier resolution,
or aggregation. Writer paths otherwise governed by ADR-0007 and ADR-0011
gain only these narrowly governed persistence/keyspace obligations and must
comply with ADR-0008 ACL/Lua-key rules and ADR-0009 disabled-default AOF
replay authority. Every projected fact is reread from its authoritative
record and cross-validated before use; any metadata/record disagreement
fails closed as structural `unavailable` with no trace body, per ADR-0013
Decisions 9 and 10.

### 2. Delegation and yield discovery

Delegation discovery uses complete, bounded `SMEMBERS` reads of all three
per-parent SETs — `task.consumed_grants:{parent}`,
`task.delegation_decisions:{parent}`, and `task.consumed_waves:{parent}` —
with exact set-equality reread per ADR-0013 Decision 10, not isolated
`SISMEMBER` spot checks. For each consumed grant ID the assembler:

1. reads the grant at `task.authority_grant:{root}:{grant_id}`;
2. follows `issued_to_assignment_id` to the single discriminated yield read
   at `task.assignment_yield:{parent}:{assignment_id}` (section 2.1);
3. follows `proposal_id` to the proposal record
   (`task.delegation_proposal:{parent}:{proposal}` for v1,
   `task.delegation_wave_proposal:{parent}:{proposal}` for waves);
4. confirms `delegation_decision_id` membership in the complete
   `task.delegation_decisions:{parent}` set;
5. preserves the chain consumed grant -> authority grant ->
   issued assignment -> yield -> proposal -> delegation-decision membership;
6. cross-checks parent, root, assignment, proposal, decision, grant, child,
   and wave identifiers in both directions where present: grant
   `root_task_id` against the queried root, grant `issued_to_assignment_id`
   against the yield `assignment_id`, yield `proposal_id` against the
   proposal `proposal_id`, yield and proposal `delegation_decision_id`
   against the delegation-decision set member, proposal and yield child IDs
   against each other, both against authoritative
   `task.children:{parent}` membership, and each child against its own
   lineage (`task_id`, `parent_task_id`, `root_task_id`).

Any partial link — any expected link present while another expected link in
the chain is absent, mismatched, or corrupt — fails closed as structural
`unavailable` with no trace body. Wholesale absence on a non-delegating
path is legitimate absence only when the complete bounded evidence is
consistently absent/empty: consumed grants, consumed waves, and
delegation decisions all absent/empty, no child membership, and the latest
continuation absent or consistently non-collaborative. Proposal and yield
absence can be checked only where an authoritative identifier is
independently available; the assembler never invents or scans for IDs. The
chain uses only exact keys and bounded per-task `SMEMBERS` reads; it never
depends on telemetry, caller-held transient IDs, proof material, or
keyspace scans. Replay and conflict behavior is unchanged: same-proposal
replay returns the existing child, and grant double-use or conflicting
payloads keep failing closed (`PROPOSAL_CONFLICT`, `YIELD_ALREADY_EXISTS`,
`GRANT_ALREADY_CONSUMED`, `WAVE_ALREADY_CONSUMED`).

#### 2.1 Shared assignment-yield keyspace

Both yield types share one discriminated authoritative read over
`task.assignment_yield:{parent}:{assignment_id}`. The assembler parses the
stored payload as a v1 `AssignmentYieldRecord` only when contract version,
yield reason, and continuation version consistently identify single
delegation (`delegation_proposal` with continuation version 1), and as a
v2 `WaveYieldRecord` only when those fields consistently identify wave
delegation (`delegation_wave` with continuation version 2). The selected
yield type is cross-checked against the authority-grant version and the
continuation/wave evidence (v1 grant/proposal/continuation versus v2
grant/wave-proposal/continuation). Unknown, contradictory, malformed, or
ambiguous discriminator combinations fail closed. After a validation
failure the assembler does not fall back to parsing the same payload as
the other type. `RedisGateway` and the in-memory fake provide parity for
both absence and corruption: a missing key reads as absent, an undecodable
or discriminator-invalid payload fails closed, and neither surface coerces
one yield type into the other.

### 3. Recovery discovery representation

A per-task SET, `task.recovery_decisions:{task}`, holding the successful
recovery decision IDs for that task. Each member names a
`RecoveryDecisionRecord` at `task.recovery_decision:{task}:{id}`.

The index is created lazily and atomically: both resolve Lua scripts
(`RESOLVE_EXPIRED_CLAIM_LUA` and
`RESOLVE_WAVE_CHILD_EXPIRED_CLAIM_LUA`) `SADD` the fresh decision ID in the
same atomic commit that stores the decision record, only on a fresh
successful recovery decision in either resolve path. Same-ID/same-fingerprint
replay performs zero writes, including zero index writes; a changed
fingerprint under an existing decision ID fails closed as
`DECISION_CONFLICT`. No task-registration, claim, acceptance, or completion
path changes. No empty collection is initialized at task creation: Redis
does not persist empty SETs, and no registration script creates empty sets
today.

Every index member is validated before key construction: valid UTF-8,
non-empty, exact unstripped representation, and the existing
repository-compatible identifier byte/format bound. No recovery-ID byte
bound was established in the inspected contracts, so this ADR invents none;
the prerequisite foundation contract must set that bound. Each indexed
decision record is then cross-checked: member equals
`record.recovery_decision_id`, `record.task_id` equals the queried task, and
`record.semantic_fingerprint` equals the recomputed fingerprint from the
command fields. `semantic_fingerprint` is validation-only and is never
projected.

Display ordering is derived deterministically from the typed records —
`expired_fencing_epoch` as the primary causal key, then normalized
`resolved_at` (canonical UTC, validated), tie-broken by
`recovery_decision_id` — since `SMEMBERS` order is unspecified. Multiple
indexed recovery decisions for one task carrying the same
`expired_fencing_epoch` are contradictory and fail closed. Ordering is
presentation/correlation order only and never lifecycle authority. Reread
compares membership as a set plus the exact content of every indexed
decision record. A LIST representation is rejected: the orchestrator ACL
grants set commands but no list-read commands, and SET matches the
`consumed_grants` / `delegation_decisions` precedent with simpler Lua and
order-independent reread equality. A latest-pointer-only design is rejected
because it cannot enumerate cycles, repeating the flaw of the overwritten
expiry record; embedding linkage in the expiry record is rejected because
that record is mutable and overwritten.

### 4. Cancellation linkage

A deterministic per-wave reference key,
`task.delegation_wave_cancellation_ref:{parent}:{wave_id}`, whose value is
exactly the `cancellation_decision_id`. `CANCEL_DELEGATION_WAVE_LUA` writes
it atomically in the same commit as the cancellation record and the resolved
wave. It mirrors the `task.continuation_latest:{parent}` pointer precedent.

Strict reference rules apply. The reference is absent for unresolved/open
waves and absent for every non-`CANCELLED` resolution; it is present for a
`CANCELLED` resolution. Continued absence is reread for unresolved and
non-`CANCELLED` waves. Missing reference on `CANCELLED` legacy state fails
closed; a present reference on an absent, open, or non-`CANCELLED` wave fails
closed; a reference naming a missing, corrupt, or mismatched cancellation
record fails closed. The raw reference ID is validated before record lookup,
then cross-checked exactly: reference value equals
`record.cancellation_decision_id`, `record.parent_task_id` equals the parent,
`record.wave_id` equals the wave, record resolution is `CANCELLED`,
resolved-wave resolution is `CANCELLED`, parent status is `cancelled`, the
closed continuation is bound to the same wave and `CANCELLED` resolution,
and the parent `TerminalOutcome` is absent where the current governing
lifecycle requires absence. Final reread validates the reference, the
cancellation record, the resolved wave, and the closed continuation state
together. Phase-1 of the cancel script performs first-write checks for an
absent/correct key type, and a preexisting mismatched or wrong-type
reference fails before any write; same-ID replay validates agreement and
performs zero writes while alternate-ID replay conflicts
(`CANCELLATION_CONFLICT`); replay of legacy `CANCELLED` state lacking the
reference does not silently backfill. Changing `ResolvedDelegationWave` to
embed the ID is rejected: exact-version contracts with unknown-field
rejection plus Lua-built resolutions make embedding higher-churn for equal
atomicity, while the pointer is additive and leaves every existing persisted
resolution byte-identical. `WaveCancellationRecord` and
`cancellation_decision_id` remain validation-only and are not added to
trace-v1 projection fields.

### 5. Narrow pure-read boundary

The assembler reads through a narrow read-only structural Protocol,
provisionally named `AuthoritativeTraceReader`, containing only the pure
authoritative reads it needs. The existing `RedisGateway` and the existing
in-memory authoritative store satisfy the protocol structurally; no separate
adapter or duplicate backing fake is introduced. The assembler must not
receive the mutation-heavy `AuthoritativeTaskStore` interface and must not
be able to call the side-effecting existing `get_status`. Existing writers
and unrelated callers keep their current interfaces unchanged: existing
`AuthoritativeTaskStore` and `StateReader` behavior is unchanged for
existing callers.

Required pure seams:

- lineage and direct-child membership;
- pure stored lifecycle status: `GET task.status:{task}` only, never
  materializing claim timeouts or execution-claim expiry (the existing
  `get_status` does both and is excluded from the protocol);
- active claim presence;
- optional fence: `GET task.fence:{task}` returning the epoch or an explicit
  absent marker, preserving missing versus legitimate pre-claim `'0'`;
- typed authoritative routing read with no `agent.events` fallback: routing
  corruption (present but undecodable) is distinct from routing absence, and
  the event-stream fallback is never used;
- latest continuation pointer and versioned continuation reads;
- consumed-grant set, delegation-decision set, and consumed-wave set reads;
- authority-grant read;
- discriminated assignment-yield union read (section 2.1);
- delegation-proposal and wave-proposal reads;
- pure `ClaimExpiryRecord` read from `task.claim_expiry:{task}`;
- recovery-index cardinality and members plus the recovery-decision read;
- cancellation reference and cancellation-record reads;
- accepted/resolved-wave and other validation-only records required by the
  assembler.

Completion/outcome records use the existing `TurnCompletionStore` reads
where appropriate. Full private typed records may be read internally only
when needed for validation, but projection uses only ADR-0013 allowlisted
fields. Routing corruption is distinct from routing absence. Principal,
proof, fingerprint, rationale, candidates, payload, and free text remain
validation-only or excluded.

### 6. Atomic writer obligations

Index and reference writes occur only inside their governing Lua commits:
both resolve scripts add the decision ID to `task.recovery_decisions:{task}`
in the same commit that stores the `RecoveryDecisionRecord`, and the cancel
script sets `task.delegation_wave_cancellation_ref:{parent}:{wave_id}` in
the same commit that stores the cancellation record and the resolved wave.
For both new key families all keys pass explicitly through `KEYS[]`; no
dynamic key construction from `ARGV` is introduced. Phase 1 performs all
replay, conflict, existence, `TYPE`, and relationship checks before the
first mutating command; Phase 2 contains only prevalidated non-failing
writes. A wrong key type fails before any write. Redis Lua runtime errors
are not described as rollback-safe. Static Lua key inventory and integration
tests must include the new `KEYS[]` positions. The wave-child recovery
script validates expiry evidence before checking the decision key, while
retaining zero-write replay/conflict semantics; the single-task resolve
script checks the decision key first. Pre-serialized canonical JSON
continues to cross the Lua boundary as `ARGV`; no new Lua JSON
read-modify-write is introduced beyond one `SADD` and one `SET`.
Acceptance, claim, completion, timeout, registration, and status paths are
unchanged. The metadata can never be written without its governing immutable
record, and never without the existing replay and conflict guards.

### 7. Replay and semantic conflict behavior

Existing semantics are preserved and extended to the metadata. A retried
resolve carrying the same decision ID and semantic fingerprint returns the
existing decision without duplicating index members; a different fingerprint
under an existing decision ID keeps failing closed with
`DECISION_CONFLICT`. A retried cancellation with the same decision ID
returns the existing record and reference; an alternate ID keeps failing
closed with `CANCELLATION_CONFLICT`, and post-resolution operations keep
observing `WAVE_ALREADY_RESOLVED`. No replay path duplicates children,
outcomes, checkpoints, hints, or releases.

### 8. Exact final reread obligations and ABA implications

The ADR-0013 Decision 10 reread set grows to include the recovery index
membership, every indexed decision record, the claim-expiry record, the
cancellation reference and its cancellation record. Because the durable
fence never increments on recovery, repeated
working-to-`recovery_required`-to-claimable cycles are detectable only
through the index: membership cardinality plus member IDs make each cycle
visible, so a second recovery cannot alias the first across assembly. Set
comparison is order-independent, while turn presentation uses the
deterministic derived order from section 3; both are checked.

### 9. Recovery bounded-read policy

Reads stay bounded sequential exact-key and per-task set reads; no `SCAN`,
`KEYS`, root-wide index, pagination of one authoritative trace projection,
or new trace store is introduced, and no observability-driven recovery write
cap is introduced merely for observability. Because no lifecycle policy
bounds recovery count, no concrete numeric ceiling is set by this ADR:
inventing one would be arbitrary, and the concrete numbers remain a
separately reviewed implementation contract. The foundation implementation
contract must set a configurable reader safety bound with both count and
total-byte safeguards.

The required read order is: `SCARD` pre-check before `SMEMBERS`; fail closed
as structural `unavailable` before `SMEMBERS` when cardinality exceeds the
configured bound; `SMEMBERS` only after the pre-check passes; a
post-`SMEMBERS` cardinality comparison to detect concurrent growth or
inconsistent reads; then bounded per-record reads with both count and
total-byte safeguards. Wrong-key-type behavior and concurrent set-growth
behavior both fail closed. No silent truncation is permitted: exceeding the
bound never returns a partial trace, and no pagination reinterprets one
authoritative projection as pages. Documented tradeoff: a valid task may
remain operational while its trace v1 becomes structurally unavailable when
its recovery history exceeds the reader safety bound, because lifecycle
recovery policy is unchanged.

### 10. Legacy and mixed-version recovery semantics

The reader cannot search for arbitrary unindexed legacy recovery-decision
records: decisions are keyed by caller-supplied IDs with no enumerable
namespace, and no `SCAN` or `KEYS` is authorized. No `SCAN`, `KEYS`, online
backfill, or unsupported migration is authorized.

State-accurate behavior:

A. Current unresolved recovery cycle. A task currently in
`recovery_required` legitimately has a current `ClaimExpiryRecord` without a
`RecoveryDecisionRecord` for that cycle. On its first cycle the index may be
absent. That is in-progress authoritative state, not corruption.

B. Residual closed child. A child legitimately closed as `ended /
barrier_resolved` after expiry may retain a `ClaimExpiryRecord` without a
recovery decision for that cycle. Accepted ADR-0011/ADR-0012 state is
consumed as authoritative and is not reinterpreted as corruption.

C. Resolved recovery cycle. For any applicable non-`recovery_required`,
non-residual-closed task with current claim-expiry evidence, the expiry
identity (assignment, claim, expired fencing epoch) must match an indexed
`RecoveryDecisionRecord` where the lifecycle requires resolution. Missing
or contradictory linkage fails closed.

D. Hidden legacy records. A missing index with no discoverable recovery
evidence does not prove that no hidden pre-foundation decision ever existed.
Under the available bounded evidence, ordinary complete or in-progress
status is allowed only according to ADR-0013's authoritative state; no
invented completeness dimension is introduced.

E. Mixed-version writers. Concurrent old and new writers cannot guarantee
complete recovery history. A coordinated writer cutover is required before
trace availability is relied upon. Mixed-version state may silently omit
pre-index decisions after expiry overwrite, so perfect detection is not
claimed.

F. Same-ID legacy replay. If an existing legacy decision record lacks its
index membership, replay returns the existing result without silently
repairing or backfilling metadata. The read side consequently fails closed
where the metadata/record relationship cannot be established.

Any gap between discoverable evidence and the index, where the lifecycle
requires resolution, fails closed as structural `unavailable`. Fresh and
test deployments naturally carry complete metadata from their first
recovery onward.

### 11. Corruption and fail-closed behavior

Wrong key types, undecodable records, index members naming missing or
mismatched decision records, references naming missing or mismatched
cancellation records, membership/record disagreement, cross-root or
parent-membership mismatch, and impossible lifecycle combinations fail
closed as structural `unavailable` with no trace body, per ADR-0013
Decision 9. Missing or aged-out operational telemetry never rescues and
never condemns an authoritative trace; it moves only the telemetry
completeness dimension.

### 12. Privacy and identifier handling

The index and the reference carry only required opaque decision IDs: no
operator, principal, proof, credential, claim, prompt, output, contribution,
evidence, source, artifact, rationale, candidate, payload, or diagnostic
material. Metadata possession grants no lifecycle authority, and possession
of a decision ID grants no read, write, or resumption power. Raw metadata
IDs are validated before key construction. Demonstrated identifier bounds
are reused where genuinely applicable; no recovery-ID bound was established
in the inspected contracts, so this ADR invents none and the foundation
contract must require one. Full `RoutingDecision`, `AssignmentYieldRecord`,
`WaveYieldRecord`, `RecoveryDecisionRecord`, and `WaveCancellationRecord`
payloads may remain private internal validation inputs. Projected-identifier
cross-validation is distinct from validation-only metadata and record
cross-validation: every projected identifier is reread from its authoritative
record and cross-validated (index member against `record.task_id` and the
recomputed fingerprint) before projection. `cancellation_decision_id` and
`WaveCancellationRecord` are validation-only and are not trace-v1 projected
fields; the cancellation reference is checked against the cancellation record
and wave resolution solely to establish authoritative consistency. Only
ADR-0013 allowlisted fields may cross the trace boundary.
`cancellation_decision_id`, `semantic_fingerprint`, operator/principal IDs,
proofs, rationale, candidate dictionaries, payloads, and diagnostics remain
unprojected.

### 13. ACL, replay, and persistence

The foundation updates orchestrator key patterns for both new families
(`task.recovery_decisions:*` and
`task.delegation_wave_cancellation_ref:*`) and disabled-default write-only
AOF replay selectors (`+sadd` over `task.recovery_decisions:*`, `+set` over
`task.delegation_wave_cancellation_ref:*`), plus the canonical
default-user rendering in `redis-acl-entrypoint.sh`,
`replay_projection.json`, `audit_redis_replay.py` expectations, replay-audit
tests, Redis ACL static tests, Lua/key inventory tests, and real
Redis restart/AOF replay validation. Agent users and healthcheck authority
remain unchanged unless implementation evidence proves otherwise. Do not
overstate durability beyond existing ADR-0007/ADR-0009 guarantees: the
metadata is as durable as the decision records it is committed with, and no
more.

### 14. Delivery sequence

A separately accepted prerequisite foundation is implemented and accepted
before the assembler resumes:

1. keyspace, bound, validation, and discriminated-read contracts for the
   index and reference semantics, including identifier bounds;
2. recovery-index and cancellation-reference semantics;
3. the `AuthoritativeTraceReader` protocol;
4. the discriminated yield read;
5. pure status/routing/fence/set reads;
6. recovery and cancellation Lua metadata writes with Phase-1 key/type/replay
   guards;
7. `RedisGateway` and in-memory parity;
8. orchestrator ACLs, disabled-default AOF replay selectors, and the
   canonical `redis-acl-entrypoint` rendering;
9. `replay_projection.json`, replay audit and Lua key inventory;
10. deterministic unit, Redis integration, ACL, replay, restart/AOF,
    corruption, mixed-version/legacy, and adverse tests.

Each item carries its own review; the foundation as a whole has an
acceptance gate. The Increment 2 assembler resumes only after that gate
passes, and reuses this ADR's chain, reread, and fail-closed obligations
without restating them. The foundation authorizes no assembler, route,
telemetry, UI, or migration.

### 15. Explicit non-goals

This decision does not change lifecycle, lineage, delegation-authority,
continuation, barrier, aggregation, routing, or completion semantics; does
not introduce a trace writer, trace store, root-wide index, event fallback,
`SCAN`/`KEYS`, or additional endpoints; does not expose principals, proofs,
payloads, or evidence; does not set a numeric read ceiling; does not
authorize backfill, production reseed, or migration; and does not permit
missing or inconsistent required metadata to be represented as anything
other than fail-closed structural `unavailable`.

## Consequences and tradeoffs

Benefits: unblocks exact discovery with the smallest coherent,
precedent-matching change — per-task SETs and one pointer with the required
ACL, replay, and key-inventory updates; atomicity, idempotency, and conflict
behavior reuse the existing Lua patterns with explicit `KEYS[]` and Phase-1
guards; legacy and mixed-version states fail closed rather than tracing
incorrectly; the assembler gains a fully bounded, event-independent read
path.

Costs and limitations: two resolve scripts and one cancel script change, a
narrow read protocol structurally satisfied by one adapter plus the existing
in-memory store, orchestrator and disabled-default ACL/replay updates, and
restart/AOF validation; assembler per-call read cost grows with
recovery-cycle count up to the separately reviewed bound; discoverable missing
or inconsistent metadata fails closed, and legacy `CANCELLED` waves lacking
their required reference fail closed; mixed-version or pre-index recovery
history may be undetectably incomplete after claim-expiry overwrite, and a
missing recovery index with no discoverable recovery evidence does not prove
that no hidden legacy decision existed, so trace completeness across
pre-foundation or mixed-version recovery state is not guaranteed and
coordinated writer cutover is required before relying on recovery-history
trace completeness; the numeric bound and any
deployment-specific rollout sequencing are still to be decided in the
implementation contract; a valid task may remain operational while trace v1
is structurally unavailable over its bound.

## Alternatives considered

### A. Redis LIST of decision IDs

Rejected. The orchestrator ACL grants no list-read commands, so LIST needs
new commands plus new key patterns; an empty LIST key does not persist, so
creation-time initialization is impossible; and set semantics give
order-independent reread equality with simpler Lua.

### B. Deterministic ordering from a SET plus typed records (selected)

Selected as section 3. It reuses granted commands, the
`consumed_grants`/`delegation_decisions` precedent, and one-line atomic
writes, with deterministic presentation order derived from
`expired_fencing_epoch`, normalized `resolved_at`, and decision ID.

### C. Versioned immutable per-task recovery index document

Rejected. A read-modify-write JSON document inside Lua is more fragile
across Lua and Python encoders than one `SADD`, and byte-equality reread is
brittle where set-membership comparison is robust, for no additional
authority.

### D. Latest pointer only, or embedding in the expiry record

Rejected. A pointer cannot enumerate cycles, and the expiry record is
mutable and overwritten each cycle — both repeat the exact flaw this ADR
removes.

### E. Initializing empty recovery metadata at task creation

Rejected. Redis does not persist empty collections, so the marker cannot
exist; lazy creation on first recovery needs no registration-path changes
and distinguishes legacy state through the section-10 evidence rule.

### F. Embedding `cancellation_decision_id` in `ResolvedDelegationWave`

Rejected. Exact-version contracts with unknown-field rejection plus
Lua-built resolutions make embedding higher-churn for equal atomicity; the
deterministic pointer of section 4 is additive and leaves every persisted
resolution byte-identical.

### G. Narrow pure-read boundary (selected)

Selected as section 5. A narrow read-only structural Protocol,
provisionally named `AuthoritativeTraceReader`, carries only the pure reads
the assembler needs; the existing `RedisGateway` and existing in-memory
store satisfy it structurally with no duplicate backing fake. Extending the
mutation-heavy `AuthoritativeTaskStore` — and exposing its side-effecting
`get_status` to the assembler — is rejected as a wider boundary than the
assembler requires.

### H. A fixed numeric recovery-read ceiling in this ADR

Rejected. No repository policy bounds recovery count, so any number would
be invented. The bound and its fail-closed semantics are required here;
the number is deferred to the implementation contract.

### I. Backfilling or migrating legacy persisted state

Rejected and explicitly unauthorized. The inspected repository evidence
found no data-migration tooling for this keyspace, and keyspace scans are
prohibited; legacy states fail closed instead.

## Deferred questions

These are implementation-contract details, not permission to weaken the
decisions above:

- the concrete recovery-read bound (count, byte, or both) and its tests;
- any deployment-specific rollout sequencing beyond fail-closed detection;
- AOF rewrite/retention and hosted-environment verification, if a future
  increment depends on them;
- whether deeper future collaboration policy revisits traversal, as already
  flagged by ADR-0013.
