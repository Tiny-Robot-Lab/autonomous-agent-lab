# ADR 0017: Execution Story, Minimal Governed Operator Projection

Status: Accepted
Date accepted: 2026-12-20
Related issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/321
Supersedes: ADR 0013 Decision 11 and its field source-of-truth table, only for the new trace contract version (v2); trace v1 is unchanged

## Review status

**Accepted (ES-0 architecture)** by the human maintainer (Tom Halsan) on 2026-12-20. The maintainer accepts
C-min + B and D1. D2-D7 stay open and are decided at their gates (§11). Textual closure and acceptance are not
implementation evidence.

Acceptance authorizes no implementation, tests, repository change, host access or deployment. Each gate in §11
needs its own explicit human authorization.

Baseline for the source citations below: tree `84852cb3327cd830ded5cfa38592bf9ef04e3d55` (merge commit
`806e37477959d029b4ff993e89ace73ac7be99d5`). Line numbers will drift as the code changes.

The detailed review record (findings disposition, Muse findings and review closure, with the remaining
implementation evidence obligations) is in
[execution-story-es-0-review-record.md](../review/execution-story-es-0-review-record.md). That record is
reported from the maintainer's statements. Muse XHigh returned APPROVE WITH NON-BLOCKING FINDINGS on rev 3 and
has not reviewed rev 4 or this accepted text.

Finding identifiers used below (F-nn, X-nn, N-nn, N-A..N-C, O-1) are defined in that review record.

Path keys: `O/` = `services/orchestrator/src/orchestrator/`; `R` = `O/infrastructure/redis_adapter.py`;
`A` = `O/application/trace_assembly.py`; `W` = `packages/contracts/src/agent_contracts/delegation_wave.py`;
`T` = `.../agent_contracts/trace_projection.py`; `ADR11`, `ADR13`, `ADR14` = the accepted ADR files in `docs/adr/`.

---

## Decision record

### 1. Context

Execution Story is a non-real-time, operator-readable account of what was delegated, what is recorded for each
branch, why the parent stopped waiting when a recorded resolution and policy support it, whether the root task
finished, and what is unknown.

trace-v1 projects lineage, turns, delegation, outcomes, recovery and operational telemetry. It does not project
lifecycle status, barrier policy, threshold or wave resolution (`T:1911-1919`, `T:1023-1038`). From source
reading, PARTIAL satisfaction with a residual child, WAIT_ALL timeout and operator cancellation can therefore
look alike. This has not been reproduced by running the assembler.

The public collaboration and result routes are not story sources.

Governing: ADR-0011, ADR-0013, ADR-0014. This ADR supersedes only ADR-0013 Decision 11 and its field
source-of-truth table, and only for the new contract version.

### 2. Decision

1. **C-min.** A new contract version of the authenticated operator projection, assembled by the existing single
   authoritative assembler with its existing final reread. No second reader, store, writer, event-derived
   lifecycle authority or cross-endpoint stitching.
2. **B.** A deterministic, side-effect-free explanation engine over the validated C-min projection, using closed
   templates. No generated rationale.
3. **trace-v1 is unchanged**, in response bytes and behavior.
4. `trace_reader` is required. No Console integration and no anonymous access.

### 3. Added fields

| Field | Scope | Preferred source | Presence |
|---|---|---|---|
| `lifecycle_status` | root and every required child | `task.status:{task}` via `get_stored_status` | required on every task entry |
| `wave.resolution` | root | resolved wave record | key always present in `wave`; null only while unresolved |
| `wave.barrier_policy` | root | accepted wave record | required; discriminates the shape |
| `wave.required_success_fraction` | root | accepted wave record | PARTIAL only |
| `wave.required_success_count` | root | accepted wave record | PARTIAL only |
| `projection_scope` (version, depth, wave and child bounds) | envelope | contract constants | required |

`wave` is absent when there is no delegation and for single (v1) delegation.

**Status scope (X-06).** Root plus required children, nothing else. Every accepted wave child is required
(`required_child_task_ids`, `A:949-965`); the single child of a v1 delegation is included. 2 to 4 children per
wave (`W:35-36`), depth 1.

**`lifecycle_status` vocabulary** (closed): `TaskLifecycleStatus` (`agent_contracts/lifecycle.py:4-15`) plus
`ended / barrier_resolved` (`W:70-73`), which is valid for children only.

### 4. Resolution and parent lifecycle (X-01)

**Transition made by the resolving operation** (ADR11:196-228):

| `wave.resolution` | Parent transition | Continuation | Script write |
|---|---|---|---|
| `SATISFIED` | `resumable` | released | `R:11572`, `R:12216` |
| `UNSATISFIABLE` | `resumable` | released | `R:11572`, `R:12216` |
| `TIMED_OUT` | `resumable` | released | `R:13269` |
| `CANCELLED` | `cancelled`: terminal, no resumption | closed, resolution null | `R:13488` |

**Valid observed pairs.** A later read sees the parent's current status, so templates gate on this set:

| `wave.resolution` | Allowed parent `lifecycle_status` |
|---|---|
| null | `waiting_for_children` |
| `SATISFIED`, `UNSATISFIABLE`, `TIMED_OUT` | `resumable`, `working`, `recovery_required`, `completed`, `failed` |
| `CANCELLED` | `cancelled` |

Any other pair fails closed with no narrative. `WAIT_ALL` with `UNSATISFIABLE` also fails closed (`W:960`).

**New validation required, v2 only (§5a).** The existing assembler rejects an unresolved wave outside `waiting_for_children`
(`A:1004`) and a `cancelled` parent without a `CANCELLED` wave, and the reverse (`A:1061-1072`, `A:1121-1124`).
No rule was found rejecting a `SATISFIED`, `UNSATISFIABLE` or `TIMED_OUT` wave whose parent is still
`waiting_for_children` (compare the allow-list for single delegation at `A:832-855`). The v2 projection must
enforce the pair table. v1 keeps its current behavior.

ADR11:302-304 allows a later action to terminate a resumable parent after `SATISFIED`. No writer doing so was
found, and `A:1061-1072` rejects `cancelled` with that resolution. A future writer must revise this table.

`CANCELLED` is read from the resolved wave, because the closed continuation carries no resolution
(`A:971-981`). A resolution is immutable; the first commit wins (ADR11:272-305).

**Resumable, resumed, completed.** `resumable` means released and eligible to be claimed, nothing more.
"Resumed" may be stated only from a turn with `execution_kind = resumed_continuation`. "Completed" is defined
in §4a.

### 4a. Three meanings of "complete" (X-04)

| Value | Says | Never say |
|---|---|---|
| `structural_status = complete` | records are consistent and in a settled configuration; includes a `resumable` parent (`A:1331-1364`) | the task finished |
| `lifecycle_status = completed` | the task completed, as recorded | every child succeeded |
| turn `terminal_status = completed` | that turn's task has a canonical completed outcome | the root or collaboration completed |

`telemetry_status = complete` is a fourth, unrelated use. Any display of `structural_status` must show the
root's `lifecycle_status` beside it. `failed` and `cancelled` are finished but not completed.

### 5. Barrier policy and threshold (X-02)

`wave` is one of two shapes, discriminated by `barrier_policy`:

```text
{ "barrier_policy": "WAIT_ALL", "resolution": <enum|null> }
{ "barrier_policy": "PARTIAL",  "resolution": <enum|null>,
  "required_success_fraction": { "numerator": int, "denominator": int },
  "required_success_count": int }
```

- WAIT_ALL: fraction and count keys are absent, not null; presence is rejected (`W:474-478`). It is satisfied
  when every child is terminal, not when every child succeeded (ADR11:153-157).
- PARTIAL: the fraction is required (`W:483`), with `0 < n/d <= 1`, canonical and GCD-reduced (`W:183-208`).
  The count must equal `ceil(children * n / d)` in integer arithmetic (`W:210-218`, `W:484-489`).
- The contract canonicalizes via GCD reduction; v2 carries the canonical numerator and denominator.
- The display string from `render_required_success` (`O/application/contribution_projection.py:324`) is
  never a schema or an input.

**New validation required, v2 only (§5a).** `A:943-969` compares accepted and resolved waves on parent, wave
ID, child set and state, not on policy, fraction or count. The v2 projection must fail closed on any policy or
threshold disagreement before producing output.

### 5a. Where the v2 checks live (N-A)

- The accepted/resolved policy and threshold checks and the §4 pair check belong to the **v2 projection
  only**.
- Their input is the authoritative snapshot that has already been validated and reread (`A:1690-1706`), which
  already holds `status`, `accepted_wave` and `resolved_wave` (`A:158-204`). No fresh read.
- They are **not** added to the shared v1 validation or assembly path. v1 response bytes and behavior are
  preserved, including for records v2 rejects.
- Today the assembler returns only the v1 candidate (`A:1577`, `A:1690-1706`). Implementation therefore needs
  a seam that hands the validated snapshot to the v2 projection without changing what v1 reads, checks or
  returns.
- On failure v2 returns no projection and no narrative: the same fail-closed error class as other
  authoritative contradictions. Operator wording is D6.

**Implementation acceptance requirement (not yet written or run).** An adverse fixture whose accepted and
resolved waves are each valid but disagree on policy or threshold must show:

1. v1 returns the same bytes as before the change, with `structural_status = complete`; and
2. v2 is unavailable, failing closed with no partial output.

A second fixture, a `SATISFIED` wave with a `waiting_for_children` parent, must show v1 unchanged and v2
failing closed. From source reading v1 would report `in_progress` there (`A:1340`).

### 6. Status scope and uncertainty

- `lifecycle_status` is the **recorded** status. Deadlines are not evaluated. A task whose claim deadline or
  execution claim has passed can still be recorded `pending` or `working` until some other operation
  materializes it. Templates say "recorded as", never "is running" or "is waiting for an agent".
- The reread detects change between two sequential reads; it is not a snapshot (`A:1690-1706`, ADR13:532).
  `accepted_wave`, `resolved_wave` and `status` are already part of the compared snapshot (`A:158-204`).
- A due expiry must never be described as already materialized, and a deadline passing is never inferred (X-08).
- A reread mismatch currently surfaces as the same 500 as corruption (`O/presentation/api.py`, trace handler).
  Operator wording must not assert corruption for this case unless the two are distinguished.
- Telemetry never supplies or overrides lifecycle facts. Telemetry storage failure currently returns 503 for
  the whole trace; this ADR does not change that.

### 7. Version compatibility (X-03)

- **trace-v1 must stay byte-identical** for the same stored records and telemetry: same route, types,
  allowlists, field-source map and serialization. ES-1 must create v1 golden byte fixtures, captured from the
  baseline before any change, and verify byte identity. **Status: NEEDS EVIDENCE.**
- v2 is a separate contract type. Selector (proposed): the path `/api/tasks/{root_task_id}/trace/v{version}`,
  accepting `2` only. An unsupported version gets a 4xx (400; a non-integer may give the framework's 422).
  Authentication and capability checks run first.
- The existing route (`O/presentation/api.py:1363-1367`) keeps returning v1. No header or query negotiation.
- The v2 parser requires `version` to be present and exactly 2, and rejects unknown fields. v1 `from_dict`
  treats a missing version as 1 (`T:2161`); v2 must not.
- v1 already rejects version 2 and unknown fields (`T:1050-1056`, `T:2031`, `T:2152`).
- No consumer of the trace response was found outside the orchestrator. External consumers are unknown.

### 7a. Field governance (X-05)

For v2 only, leaving v1 registries untouched:

- Extend the field-source map (`T:617`) and the task and root allowlists (`T:1911`, `T:2078`) with §3.
- Revise the validation-only list (`T:1023-1038`): stored status (`T:1025`) and wave resolution and policy
  (`T:1034`) become projected for the §3 fields only. Membership entries and everything else remain
  validation-only.
- Keep validation-only and unprojected: `triggering_child_task_id`, `triggering_assignment_id`,
  `triggering_fencing_epoch` (`W:797-799`), `operator_principal_id`, `semantic_fingerprint`.
- The nested denylist (`T:214-353`, applied recursively at `T:354-376`) already holds `operator_principal_id`
  and `semantic_fingerprint`. It does not hold the `triggering_*` names; add them to the v2 denylist.
- By inspection, no §3 key or nested key collides with the denylist. `evidence` and `provenance` **are**
  denylisted, so explanation objects use `basis` and `category`.

### 8. Provenance and statement categories

- Each projected field has one preferred source, listed in a closed, versioned field-source map (§7a).
- Each explanation statement carries a template ID, a `category`, and `basis`: the `(task_id, field)` pairs it
  rests on.
- Categories: **recorded**, **derived** (from a named invariant), **operational** (telemetry, possibly
  partial), **unknown** (not retained or not provable).
- A statement is emitted only if every referenced field is present, and barrier statements only for a pair
  allowed by §4.
- Never emitted: why an agent was chosen, motive, who cancelled or when, order between sibling turns, use of a
  contribution in synthesis.
- Excluded: principals, proofs, credentials, prompts, outputs, contributions, source URLs, rationale and raw
  event detail.

### 9. Alternatives

Console reuse: rejected (authorization boundary, content, separate reads). B alone: rejected, cannot state why
the parent stopped waiting. Broad C (timestamps, cancellation details, event ledger): rejected for the first
release. New store or event reconstruction: rejected.

### 10. Separate reliability work (X-09)

Not decided or changed by this ADR.

- **N-01:** anonymous `GET /api/tasks/{id}/collaboration` **and** `.../result` can materialize due expiry. This
  is deliberate under ADR-0007 and asserted by `tests/test_issue_223_redis.py:771`; the open question is
  anonymous triggering. The `.../result` portion is to be confirmed with exact call-site evidence in the
  separate reliability issue. The `.../collaboration` `get_status` finding is verified from source.
  Investigation leads for `.../result`, from source reading and **not runtime verification**: route
  `O/presentation/api.py:155-160`; write branches `R:14279` and `R:14316`.
- **N-02:** the collaboration response can combine different instants.
- Both are source findings; no isolated reproduction was authorized or run. A separate issue is filed before
  ES-2. Its resolution does **not** block pure trace reads, which never call `get_status`.
- **N-03** is a semantic constraint carried into §4 and §4a.
- **#281 and #282** remain separate runtime reliability work. #281 as written does not replace the expiry
  triggers in N-01.
- **Writer cutover precondition:** ADR-0014 requires a coordinated writer cutover before trace availability is
  relied upon, because mixed-version writers can silently omit recovery history
  (ADR14 "E. Mixed-version writers", lines 506-510). Whether any environment meets it is **unverified**.

### 11. Gates (X-07)

Each gate needs its own explicit human authorization. Accepting this ADR grants none of them.

| Gate | Decisions required first | Exit criteria |
|---|---|---|
| ES-0 ADR acceptance | D1; closure review passed | human acceptance recorded |
| ES-1 inert contract and engine | D2 version selector, D7 threshold schema | v2 types, strict parser, field map, denylist, templates; tests for §4, §4a, §5, §7; v1 golden byte fixtures created from baseline and byte identity verified |
| ES-2 assembler extension | D2, D7 confirmed against ES-1; N-01/N-02 issue filed | §4 and §5 checks in the v2 projection only (§5a); both §5a adverse fixtures; v1 byte identity re-verified; reread and privacy tests; no new reader, store read or ACL grant |
| ES-3 operator delivery | D3 credential, D4 reader, D6 error wording; writer cutover addressed | 401/403 tests; CLI or JSON reader; one real Redis/ACL exercise |

No `trace_reader` credential is created by default, and none is added before ES-3 authorization.

Required test histories: normal wave; PARTIAL satisfied with residual; PARTIAL unsatisfiable; WAIT_ALL
timeout; cancellation; released but not resumed; resumed and failed; recovery unresolved and resolved; due but
not materialized; accepted/resolved policy mismatch; each disallowed pair; missing and unsupported version; v1
byte identity; unauthorized access.

---

## Human decisions

**Decided at ES-0**

- D1. **Yes (accepted 2026-12-20).** Execution Story must explain why the parent proceeded or stopped waiting,
  where authoritative evidence supports it.

**Open, governed at the gates in §11** (D5 gates nothing)

- D2. Version selector: path (proposed) or another explicit form.
- D3. Who holds `trace_reader`, and how is it provisioned? The generator creates none (`README.md:65`).
- D4. Script or CLI first (proposed), or wait for an operator UI.
- D5. Should the N-01/N-02 isolated reproduction be authorized, and when? Not required by any gate above.
- D6. Is a 500 on an actively changing task acceptable for the first release?
- D7. Threshold schema: project fraction and count (proposed) or fraction only.
