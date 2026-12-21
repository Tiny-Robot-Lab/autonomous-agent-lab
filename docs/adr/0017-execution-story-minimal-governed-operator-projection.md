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

---

## Addendum 1: decisions at ES-3

This addendum is append-only. It records the decisions D2, D3, D4, D6 and D7, and the telemetry position, that
§11 assigned to the ES-3 gate. Nothing above this line is edited, and where an earlier sentence is superseded
the earlier text stays as the historical record. The ES-0 architecture (C-min, B, D1) is unchanged.

**Status.** The maintainer (Tom Halsan) and the Copilot review accepted this direction in principle and
authorized bounded ES-3 repository implementation. The text below is the implementation record and is formally
accepted only when the maintainer accepts it at review. Acceptance of this addendum does not authorize
credential minting, Redis or host access, candidate publication, deployment or acceptance of any environment.

Baseline for this addendum: `origin/main` `f469c051b989d57ed907ae74ab68da5805fa02fb` (ES-2, PR #327).

### Decisions

- **D2, version selector.** The structural projection is `GET /api/tasks/{root_task_id}/trace/v2`, a literal
  path. There is no version parameter and no negotiation. Any other version-shaped path (`/trace/v3`,
  `/trace/V2`, `/execution-story/v2`) is answered by the router with 404 before authentication runs, so it
  discloses nothing. `GET /api/tasks/{root_task_id}/trace` stays trace-v1 with unchanged bytes and behavior.
- **D7, threshold schema.** `PARTIAL` projects the canonical GCD-reduced fraction and the derived success count,
  which is validated as `ceil(children * numerator / denominator)`. `WAIT_ALL` omits both keys. This matches §3
  and §5 and the ES-1B contract. No change is needed to those sections.
- **D4, operator delivery.** The server generates the Execution Story. `GET
  /api/tasks/{root_task_id}/execution-story/v1` returns exactly `ExecutionStory.to_dict()` (ES-1C), built by
  the pure `build_execution_story` from the one validated trace-v2 projection of that request. It is a separate
  response from `/trace/v2`, not a wrapper. The path version is `story_version`; the body also carries
  `template_registry_version` and `trace_version`. No client generates an authoritative narrative. Each request
  makes one authoritative v2 assembly through the existing assembler and its final reread: no second reader,
  store, writer or snapshot. No Console integration and no anonymous access. The story's `basis` references name
  fields of the trace-v2 vocabulary; they are not verifiable against a separately fetched projection, because
  that fetch is a different read.
- **Authorization.** Both routes use the existing bearer dependency and require the exact `trace_reader`
  capability. Missing or invalid credentials give 401, an inactive principal gives 403 at the dependency, and a
  principal without `trace_reader` gives 403. No execution capability, assignment ownership, recovery or wave
  operator capability grants access. No assignment proof is read.
- **D6, error mapping.** On the two new routes, a detected change between the first read and the complete final
  reread (`AuthoritativeStateChangedError`, a subclass of `CorruptAuthoritativeRecordError`, raised only at
  the final-reread comparison) is a fixed 409, "Task records changed while being read. Retry." Every other
  authoritative validation failure, including the v2-only policy and pair checks and a failure of the engine on a
  validated projection, is one fixed 500, "Task records could not be validated.", which never claims corruption.
  A torn read during the first pass can only appear as the 500. No `str(exc)` reaches a response, and the server log for these two outcomes records only the outcome and the
  exception class (not the message, record content, credential or caller-chosen task ID). Trace-v1 is
  unchanged: its handlers catch the base class, so a final-reread change still returns v1's existing 500 and
  response bytes. The early root-lineage comparison is not the final reread and stays the base error.
- **D3, `trace_reader` holder, Option Y.** An optional setting `TRACE_READER_PRINCIPAL_JSON` carries exactly one
  registry-shaped principal that authorizes exactly `trace_reader`. It is merged into the runtime principal
  registry and validated by the existing `validate_principal_config_registry` (unique digest, unique active
  bound agent, explicit `active`, no unexpected fields). A missing base registry, malformed JSON, a capability set
  other than `["trace_reader"]`, or a principal ID that duplicates a configured principal fails startup with a
  fixed message that does not echo the value. When the key is absent, behavior is today's four-principal default.
  The maintainer holds the credential. The principal has no Redis identity, so there is no ACL change and no new
  Redis authority. A trace principal inside `RUNTIME_PRINCIPALS_JSON` is deliberately not used: the ADR-0016
  credential generator, recovery controller and privileged helper each pin exactly four principals, and none of
  them is modified by ES-3. The key is a bare pass-through on the orchestrator in `compose.yaml`. The independent
  utility `scripts/mint_trace_reader_principal.py` prints one non-secret registry entry, writes the token only to
  a new 0600 file, takes the pepper from a 0600 file without normalizing it, and has no secret in argv. It has
  not been run for any real credential. Rotating the pepper (`generate_runtime_credentials.py --rotate`)
  invalidates the digest, so the trace reader fails closed (401) until a new entry is minted. Revocation is
  `active: false` (403) or removal (401), followed by an orchestrator restart (principals load at startup).
  Permanent first-class support for a fifth principal in the governed recovery tooling is a separate ADR-0016
  follow-up and is not part of ES-3.
- **Telemetry, T1.** Trace-v2 and the story are structural only. Neither queries `agent.events`, so neither can
  return the 503 that trace-v1 returns when telemetry storage fails. Their `telemetry_status` is `not_recorded`,
  which on these paths means telemetry was not queried. It does not show that no events occurred. The ES-1C
  template `es.telemetry.root.not_recorded` (category `unknown`) now reads: "Operational telemetry is not
  included in this projection. This does not show that none occurred." The engine knows only what the
  projection contains, so the wording claims no mechanism. No consumer of the story existed and no release
  contained it, so `template_registry_version` stays 1. After `/execution-story/v1` is first served outside this
  repository, any message or template change must bump `template_registry_version`. Attaching telemetry to the
  story is not decided here and needs its own gate.

### Historical wording this addendum supersedes

| Where | Earlier text | Disposition |
|---|---|---|
| §7, "Selector (proposed)" | the path `/trace/v{version}`, accepting `2` only, an unsupported version gets a 4xx, and authentication and capability checks run first | Superseded by D2 for the version selector and the unsupported-version response. Authentication and capability still run first on the literal routes. |
| §6, third bullet | a reread mismatch is the same 500 as corruption and operator wording must not assert corruption | Resolved for the new routes by D6. Still true of trace-v1. |
| §11, ES-3 row | "CLI or JSON reader" | Satisfied by the JSON story route under D4. No CLI is required. |
| Human decisions D2, D3, D4, D6, D7 | open, with proposals marked "(proposed)" | Decided above. D5 remains unrequired and unauthorized. |

### What this addendum does not decide or change

- §3 added fields, §4 and §4a lifecycle and completion meanings, §5 and §5a schema and checks, §7a field
  governance and §8 provenance categories are unchanged.
- N-01, N-02, #326, #281 and #282 are untouched, and no expiry materialization trigger is removed. In the
  hermetic in-memory tests the new routes make only reader calls and never `get_status`; that is not Redis evidence.
- Writer cutover (§10) is not claimed achieved for any environment. Before a newly generated trace is relied
  on, the maintainer needs evidence of the running orchestrator revision (candidate manifest, image digest and
  revision label before and after the task), no second writer running, and a root task created after that
  observation. Records written before cutover are not covered.
- The §11 ES-3 exit criterion "one real Redis/ACL exercise" has local, disposable evidence only:
  `tests/test_issue_321_es3_live_redis_http.py` (opt-in, `live_redis_acl`) ran the real uvicorn entry point
  against Redis 7.4.12 with the real ACL template and synthetic credentials, and passed three consecutive
  local runs. It observed no Redis writes, no `agent.events` access and no ACL denials from the new routes,
  and trace-v1 bytes identical to the ES-2 baseline. It is not an agents-dev or any deployed-environment
  demonstration, which needs separate authorization. 409 and 503 were not reproduced live.
