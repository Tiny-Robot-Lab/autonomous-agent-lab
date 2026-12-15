# ADR-0016 Increment 5 — M1 WP2 acceptance contract

> **Public derivative.** This is a sanitized public copy of the accepted private WP2 acceptance record (Revision 15, SHA-256 `8935bc3b9d1a132d6ee4c2fadd60adb916aefe70d2aedbe5c533d73f8c65a5fa`). Sanitization removed operator-private evidence paths, internal host and VM names, and an internal daemon identifier. `[private-archive]` denotes the operator's private evidence store, which is not published. `target-host` denotes the operator's home host, whose name is withheld. Evidence hashes, acceptance decisions, limitations and technical contracts are unchanged. Public project hostnames are retained where needed for technical accuracy.

- **Status**: ACCEPTANCE CRITERIA APPROVED AND FROZEN by Tom (2026-12-13), including dispositions D1–D7 (section 5). Recorded from Tom's instruction; no signature. This approves the criteria, **not** WP2 completion. This document authorizes no execution, migration or production activity.
- **Acceptance**: **WP2 HUMAN ACCEPTED** by Tom (2026-12-14), all six gates (section 17). M1 is not accepted. Earlier statements that WP2 is not accepted describe the record before that decision.
- **Revision**: 15 (2026-12-14). Revision 9 added the accepted recovery evidence, the WP2-4 findings, the WP2-5 verification and a gate assessment. Revision 10 adds the permission audit (13.1), the approved WP2-4 design direction with proposed contracts (section 14), and updates the assessment (now section 15). Revision 11 (2026-12-14) records the approved `.env` correction (14.6). Revision 12 (2026-12-14) records the approved durable binding (14.7). Revision 13 (2026-12-14) consolidates Tom's dispositions (section 16) and Cloudflare findings (12.2, 14) and reassesses the gates (section 15). Revision 14 (2026-12-14) applies Tom's contract corrections after Copilot's review (14.3, 14.4, 14.6) and records D15 to D17. Revision 15 (2026-12-14) records formal acceptance of WP2 (section 17) without changing earlier sections. Revision 3 (2026-12-13) was the frozen record; revisions 4 and 5 add only the approved post-freeze corrections PF-1 and PF-2 in section 8; revision 6 adds the integration evidence in section 9 and follow-up FU-1; revision 7 records the FU-1 implementation; Revision 8 records FU-1 closure and the WP2-2 and WP2-3 implementation (section 10). The file name keeps "draft" because the record was frozen in place.
- **Governing ADR**: [ADR-0016](../adr/0016-build-once-multi-platform-artifact-promotion-and-human-governed-deployment.md) (unchanged)
- **Governing contract**: [Pre-Production Topology Migration Architecture and M0 Evidence Contract](../candidate-preprod-topology-migration-increment-5.md) ("contract"; header status "Proposed"; unchanged)
- **Governing design**: ADR-0016 Increment 5 M1 WP0 design record, revision 1, SHA-256 `dc5b02ff38a8ce1a9f3a7031ba2393e17720d4d85df72027985d1188e69930c7` ("design"; unchanged)
- **Baseline**: branch `docs/adr-0016-m0-command-review`, HEAD `146f0fc65be37b203138a2064646aaa2c3c9ae16`. Untracked: `docs/review/`, nine `scripts/candidate_preprod_migration_*.py` modules and four `tests/test_issue_adr0016_increment5_migration_*.py` modules.
- **Code statements** ("state at acceptance") come from reading code, not running it, before any WP2 change. At that point the nine modules were byte-identical to the frozen copy used in REAL-003.
- **Labels**: **WP2** mandatory for WP2 acceptance; **PRE-M2A** required before the M2A read-only preflight; **PRE-M2B** required before the M2B go/no-go; **LATER** M2C or M3; **OPT** optional hardening, never gating.

---

## 1. History and nomenclature

### 1.1 Work-package labels

The M0 evidence review, section 17, **proposed** five packages:

| Label | Proposed scope |
| :-- | :-- |
| M1-WP1 | Ingress and maintenance integration |
| M1-WP2 | Transfer strategy, capacity formula, xattr resolution |
| M1-WP3 | Compose 5.8.1 throwaway volume-adoption proof |
| M1-WP4 | `.env` placement and project-name precedence |
| M1-WP5 | Closed migration tooling, ratified lock, suppression, clean-stop gate |

The later labels "WP1" (isolated integration, REAL-003) and "WP2" (this record) belong to a different implementation grouping. They do not map to M1-WP1 through M1-WP5. Contract section 17 defines no work packages.

### 1.2 Accepted history (preserved)

- WP1, in the later grouping, is human accepted.
- Tom formally accepted REAL-003 (`TOM-ADR0016-I5-M1-ISO-REAL-003`, `ISOLATED_REAL_INTEGRATION_OBSERVED`) within its bounded isolated integration scope and bounded WP1 implementation scope.
- That acceptance does **not** complete any of M1-WP1 through M1-WP5, M1 itself, or migration readiness.
- REAL-003 observed: ACL/xattr detection and refusal; mover metadata preservation; a real clean Redis stop; one verified copy; a guarded target start with authenticated health and 29 of 29 reads; refusal of a forced kill. Maintenance, restart suppression and writer stop were synthetic stand-ins. Restoration, rollback, reboot, application services and real data were not exercised.
- **U1 (ACL/xattr)**: formally closed by Tom on the M1-A1 probe of the live source volume (all six nodes inspected, no ACL or other xattrs). The closure covers source capability only, not target filesystem behaviour, copy flags or strategy selection.
- **M1-A2** (Compose 5.8.1 no-start behaviour) was accepted by Tom. The later ADOPT-001 and REAL-003 runs add isolated evidence on adoption. This record does not assess M1-WP3 as a whole.

### 1.3 Design acceptance status

- **Design revision 1 is formally accepted by Tom** (2026-12-13, disposition D6), including the reading that only `appendonlydir` may exist as a directory beneath the volume root and the single snapshot file stays at the root.
- The design file is unchanged; its header still reads "PROPOSED, awaiting human acceptance". This record is the acceptance record.
- Implementation and REAL-003 used exactly the design hash above.
- Strategy A remains conditional as the design states, subject to M1 verification.

### 1.4 What WP2 acceptance is not

WP2 acceptance is not M1 acceptance. Design section G criteria 1–10 remain the M1 criteria. Only criterion 9 is taken up here (WP2-4). The status of the others is not assessed by this record.

---

## 2. Recovery authority — approved boundary

This section is the approved WP2 recovery boundary. It defines no executable transition.

### 2.1 Boundary

**In WP2**: durable reopening of interrupted sessions; human-authorized recovery eligibility; separate restart-policy restoration with exact restoration and verification; refusal of unsupported rollback classes.

**Not in WP2**: any old-stack restart, any rollback action, any retry. None of these is ever automatic. Complete live rollback execution sits behind a separately authorized PRE-M2B gate.

**Why this needs design**: today a closed session can never be reopened, and after a restart the only operation is `recover_after_interruption`, which records the interruption and needs no authorization. `RESTART_RESTORATION` and `ROLLBACK` exist as authorization actions with nothing behind them. A session record (not in the repository) holds that Tom made "separately authorized transitions for later restoration and rollback actions" a controller-integration requirement at Increment 2 review. This boundary meets the restoration part in WP2 and moves rollback execution to PRE-M2B (approved, D1).

### 2.2 Requirements the design of these transitions must meet

1. **Reopening**: authorized by its own `RECOVERY_SESSION` authorization (approved, D2; not yet implemented); bound to the same `migration_id`, candidate, manifest, source and policy; single updater; monotonic revision. It does not clear `interrupted_from`, resume the migration or grant any further action.
2. **Reconciliation**: the lock is compared with fresh live observation. The lock alone never establishes a rollback class. Disagreement, missing or stale evidence, or an unreadable lock means refusal.
3. **Authorization consumption**: single use, burned durably before any effect, as for existing authorizations. One authorization covers one action. Restoration, reopening, target shutdown, old-stack restart and rollback never imply one another. Old-stack restart and target shutdown each have their own authority (approved, D7).
4. **Target shutdown**: no old-stack restart is eligible while any target Redis or application container is running, restarting or paused (contract sections 5 item 5 and 12 class F). Stopping the target is itself a mutation that needs human authorization. WP2 does not perform it.
5. **Evidence and interruption**: every recovery step writes durable evidence bound to the migration. Interruption during recovery leaves a human-review state, with no retry. Source volume, old containers, old network and lock are never removed.

### 2.3 Rollback classes (contract section 12; design section F)

| Class | Lock evidence (`interrupted_from`) | Also required | WP2 eligibility |
| :-- | :-- | :-- | :-- |
| A | `PRE_MUTATION` | — | Reported only; nothing changed |
| B | `MUTATION_STARTED` | Live proof of zero target resources and writes | Eligible for review. A restart or re-attempt needs a later, separate authorization |
| C | `TARGET_VOLUME_CREATED`, `REDIS_COPY_STARTED`, or `MUTATION_STARTED` with target resources present | Source proven unchanged; target not running | Eligible for review only if both are proven |
| D | `REDIS_COPY_COMPLETE` | Source proven unchanged; target never started | Eligible for review only if both are proven |
| E | `TARGET_REDIS_WRITE_ASSUMED` | Data-loss assessment | **Refused** in WP2 |
| F | No such state yet | Data-loss assessment and complete target shutdown | **Refused** in WP2 |
| G | Any state, after a host reboot | Re-established from live evidence | **Refused** in WP2 |

`MUTATION_STARTED` is ambiguous between B and C because the target volume is created before `TARGET_VOLUME_CREATED` is recorded. A process that is killed outright leaves a non-interrupted state until `recover_after_interruption` records it.

---

## 3. Six acceptance gates

### WP2-1 — Real restart suppression and writer stop

**Requirement**: contract section 11 items 2–4 and 9; design section A1; design section G, restart suppression steps 1–3.

**State at acceptance**: Redis clean stop **is implemented** (`CleanStopCapture.stop_redis`, `candidate_preprod_migration_collectors.py`). `suppress_restarts` and `stop_writers` have **no production implementation**. The writer guard already requires that only Redis runs on the old network and attaches the source volume.

**Sign-off**:
1. Production implementations of `suppress_restarts` and `stop_writers` exist.
2. All six old containers are set to `restart=no` and verified before the first writer stop.
3. All five writers are verified `Running=false`, `Restarting=false`, `Paused=false`.
4. Tests show refusal, with no retry, on: an unexpected container set, a failed command, a policy other than `no`, a writer still running.
5. Both are observed against real Docker in the WP2-6 run.
6. A writer confirmed force-killed halts the migration and its termination is preserved (post-freeze correction PF-1, section 8).
7. Writers stop with the approved signals and exit code 0, and the agents stop only after quiescence is proven (post-freeze correction PF-2, section 8).

| Tier | Items |
| :-- | :-- |
| WP2 | Sign-off 1–7 |
| PRE-M2A | None |
| PRE-M2B | Live use on the pre-production host, under its own suppression authorization (design section F item 8) |
| LATER | Old stack stays stopped across daemon restart and reboot (M3, TO PROVE) |
| OPT | None |

### WP2-2 — Restart-policy restoration without starting containers

**Requirement**: design section F item 8 (second sub-item); design section G, restart suppression step 4.

**State at acceptance**: original policies are validated and recorded in the lock. There is no restoration implementation.

**Sign-off**:
1. Restoration consumes its own `RESTART_RESTORATION` authorization.
2. It reapplies, to all six containers, exactly the policies recorded in the lock, and verifies each.
3. It starts no container. This is design TO PROVE and must be observed in the WP2-6 run.
4. Tests show refusal on a missing or unknown recorded policy or an unexpected container set. A partial failure is recorded and not retried.
5. Refuse while any target container is running, restarting or paused (approved, D1 and D7). No container is started.

| Tier | Items |
| :-- | :-- |
| WP2 | Sign-off 1–5 |
| PRE-M2A | None |
| PRE-M2B | Live order per D7: never a precondition of rollback; only after the target is proven stopped |
| LATER | Behaviour of restored policies across reboot (M3) |
| OPT | None |

### WP2-3 — Recovery-session reopening and rollback eligibility

**Requirement**: contract sections 9, 11 item 9 and 12; design section F. The boundary is section 2 of this record.

**State at acceptance**: no reopening, no eligibility judgment, no classification.

**Entry condition**: before code, the transition definitions meeting section 2.2 are added to this record and approved by Tom. That approval includes the ADR-threshold assessment in `docs/adr/README.md` (authorization architecture and persistent integration boundaries).

**Sign-off**:
1. An interrupted lock can be reopened durably under its own authorization; a non-interrupted or unreadable lock cannot.
2. Eligibility follows section 2.3, using lock and fresh live evidence together.
3. Classes E, F, G and every unknown or conflicting case are refused.
4. No code path stops the target, starts the old stack, copies data, retries or deletes anything.
5. Tests cover each row of section 2.3, authorization reuse, and interruption during reopening.

| Tier | Items |
| :-- | :-- |
| WP2 | Entry condition and sign-off 1–5 |
| PRE-M2A | None |
| PRE-M2B | Complete live rollback execution procedure, including the separate old-stack restart and target shutdown authorities (D7) |
| LATER | Class F and G handling with the later states |
| OPT | A standalone classifier beyond what eligibility needs |

### WP2-4 — Maintenance, ingress denial and `.env` binding contracts

**Requirement**: contract sections 10, 11 items 1–2, and 17 (M1 "maintenance integration"); design section G criterion 9 (reviewed designs and confirmed tunnel source), "Maintenance and external denial", and "Cloudflare Tunnel configuration source".

**Approved reconciliation** (D3):
- Maintenance is a **separate, operator-controlled** procedure. The migration tooling does not switch it.
- M1 "integration" means an evidence-intake contract plus a reviewed procedure.
- Live switching and external denial proof are deferred to M2B authorization. This reads contract section 10 "M1 establishes external verification" as establishing the method, not observing it live.
- **Still to be named before WP2-4 sign-off**: the maintenance mechanism and the authoritative tunnel configuration source.

**State at acceptance**: `validate_maintenance` requires `maintenance-active-verified` and `external_denial_verified`, and is applied once, when the lock is created. No producer exists. Design section G says maintenance is held through cutover; nothing re-checks it. Target creation already passes an explicit `--project-name` and `--env-file`.

**Sign-off**:
1. A reviewed intake contract states who observes denial from outside the host, how that observation reaches the evidence envelope (approved collector digest, `migration_id`, fresh timestamp, written by the trusted uid), and when it expires.
2. A reviewed procedure covers activation, external denial of `POST /api/tasks`, cache lag, and partial failure leaving maintenance on.
3. The restart suppression design and the `.env` binding design are reviewed.
4. The operator has confirmed the authoritative tunnel configuration source.
5. Tests show refusal of absent, partial or unverified maintenance evidence.
6. No tunnel ID, token, origin or internal route appears in the repository.

The procedures in 1–3 are recorded in this document when reviewed.

| Tier | Items |
| :-- | :-- |
| WP2 | Sign-off 1–6 |
| PRE-M2A | `.env` project-name state and tunnel origin recorded by the M2A preflight (design section G, "M2A entry") |
| PRE-M2B | Maintenance ready; live external denial proof; decided treatment of maintenance through cutover |
| LATER | Ingress restoration (M2C, own authorization); any recovery-helper `.env` binding, before helper installation (U7) |
| OPT | None |

### WP2-5 — Durable authority, evidence and fail-closed interruption

**Requirement**: contract sections 8 and 9; design sections C and E.

**State at acceptance**:
- Seven lock states; single updater by `flock`; monotonic revision; authorizations burned with `O_EXCL`; evidence bound to the migration and single use.
- Records are mode 0600. Both write paths `fsync` the file **and the parent directory**; replacement uses a same-directory temporary file and `os.replace`.
- The recovery helper has I/O fault hooks, but `MigrationStore` passes no `runtime`, so they are **not reachable** from migration code. Fault tests must patch the operating-system calls.
- **Known limitation**: a crash during initial lock creation can leave a partial, unreadable lock. No new run can start and `recover_after_interruption` cannot record it. It fails closed and needs manual human review.

**Lock states by need**:

| States | Needed |
| :-- | :-- |
| The existing seven, plus recovery records required by section 2 | WP2 |
| `TARGET_APPLICATION_WRITE_ASSUMED` | PRE-M2B |
| `EXTERNAL_RESTORATION_VERIFIED` | LATER (M2C) |
| `REBOOT_VERIFIED`, `COMPLETED` | LATER (M3) |

**Sign-off**:
1. Legal transitions are accepted and illegal ones refused, including recovery transitions.
2. A fault at each write step fails closed: no second run and no automatic action.
3. Evidence and lock are never written inside the repository; mode and owner are audited in the WP2-6 run.
4. The initial-creation limitation is accepted as fail-closed (D4); it needs no fix in WP2.

**Observation, not a violation**: migration code imports private functions from the recovery helper (trusted directory open, file read, atomic write, JSON parse, nonce digest) and a subprocess function from the recovery controller. A change to either affects migration durability.

| Tier | Items |
| :-- | :-- |
| WP2 | Sign-off 1–4 |
| PRE-M2A | U8: final authority and lock path, decided at M2A, before its check that no lock exists (D5) |
| PRE-M2B | `TARGET_APPLICATION_WRITE_ASSUMED`; capacity recalculated from measured host values (design section B) |
| LATER | M2C and M3 states |
| OPT | None |

### WP2-6 — Tests, one isolated integration, evidence and acceptance

**Requirement**: contract section 13; design section G; repository verification progression (`AGENTS.md` section 5).

**Sign-off**:
1. Focused tests for WP2-1 to WP2-5 pass under `.venv/bin/python -m pytest`, with no Docker, Redis or network.
2. **One** representative real isolated integration, with separate setup and execution grants: suppression, writer stop, real clean stop, an induced interruption before target creation, authorized reopening, reconciliation to class B, restoration, and verification that nothing started. Maintenance stays a stand-in and is labelled so.
3. Each demonstrated defect has a fix and a regression test. A further real run needs a new grant.
4. Evidence is archived with SHA-256 manifests, following the REAL-003 pattern.
5. Tom records acceptance.

| Tier | Items |
| :-- | :-- |
| WP2 | Sign-off 1–5 |
| PRE-M2A | M1 accepted (design section G, "M2A entry") |
| PRE-M2B | M2A results with no mandatory UNKNOWN (design section G, "M2B entry") |
| LATER | M3 reboot verification |
| OPT | Forced-kill exit-code fixture; complete Docker event capture; `vm.overcommit_memory` in the isolated VM |

---

## 4. Design-drift ledger

Dispositions approved with this record (2026-12-13).

| ID | Governing requirement | Actual difference | Classification | Disposition | Decision |
| :-- | :-- | :-- | :-- | :-- | :-- |
| DD-1 | Contract 9: proposed 11-state model, subject to M1 proof | Seven states implemented | Required clarification | Stage by need (WP2-5 table) | Approved |
| DD-2 | Contract 11 items 3 and 9; design G suppression | Suppression and writer stop have no production action. Redis stop is implemented | Genuine gap | Close in WP2-1 | No |
| DD-3 | Contract 10 and 17; design G criterion 9 | No maintenance producer or intake procedure; checked only at lock creation; contract and design differ on M1 depth | Required clarification | WP2-4 reconciliation; through-cutover treatment PRE-M2B | D3 approved |
| DD-4 | Contract 12; design F; Increment 2 gate (session record) | No reopening, eligibility, restoration or rollback | Genuine gap | Restoration and eligibility in WP2; rollback execution PRE-M2B | D1 approved |
| DD-5 | Design D and H | "Only `appendonlydir` beneath the root" is read as directories only; the snapshot file stays at the root. The contract does not state this | Required clarification | Accepted with design revision 1 | D6 approved |
| DD-6 | Contract 5 items 2–3, 8 | None. Importing shared library functions neither invokes nor expands the privileged helper | **Withdrawn** | Dependency and durability risk noted in WP2-5 | No |
| DD-7 | Design A2 item 4; G criterion 1 | The forced kill was refused by the timeout check; the exit-code path is covered only by unit test. The required rejection was observed | Previously accepted limitation (REAL-003) | OPT | No |
| DD-8 | None governing; design A2 relies on the log follow | Docker event capture was incomplete | Previously accepted limitation (REAL-003) | OPT | No |
| DD-9 | None governing | `vm.overcommit_memory` disabled in the isolated VM; host value unknown | Optional hardening | Record at M2A if convenient | No |
| DD-10 | Contract 4 names a canonical manifest digest | The canonicalization method is in code, not described in the contract | Optional hardening | Documentation follow-up | No |
| DD-11 | Design A1 item 2 judges writers by container state only | A force-killed writer satisfied it | Tightened requirement (PF-1) | Refuse and preserve evidence; design file unchanged | Approved (Tom, 2026-12-14) |
| DD-12 | Design A1 does not judge whether a task is executing when writers stop, and names no stop signal | Agents ignore `SIGTERM`; stopping them could interrupt a task | Tightened requirement (PF-2) | Per-service signal and snapshot quiescence check; design file unchanged | Approved (Tom, 2026-12-14) |

---

## 5. Human dispositions (approved by Tom, 2026-12-13)

| ID | Disposition |
| :-- | :-- |
| D1 | Recovery boundary of section 2 approved: human-governed eligibility for classes B–D, E–G refused, rollback execution PRE-M2B, restoration without container startup, restoration refused while the target runs |
| D2 | Reopening uses a separate `RECOVERY_SESSION` authorization |
| D3 | Maintenance is operator-controlled; M1 delivers intake contract and reviewed procedure; live switching and external denial proof at M2B |
| D4 | The initial-lock crash limitation is accepted as fail-closed |
| D5 | Final authority and lock path (U8) deferred to M2A |
| D6 | Design revision 1 formally accepted, including snapshot-at-volume-root |
| D7 | Restoration is never a precondition of rollback and happens only after the target is proven stopped; old-stack restart and target shutdown each need separate authority |

REAL-003 acceptance stays limited to its demonstrated isolated scope.

---

## 6. WP2 completion rule

WP2 may be accepted only when all of these hold:

1. Every **WP2** item in section 3 is met with objective evidence. A mandatory item that is UNKNOWN blocks acceptance.
2. Every demonstrated defect is corrected and has a passing regression test.
3. The required integration evidence (WP2-6 item 2) exists.
4. Every deviation in section 4 has an explicit human disposition.
5. Evidence is preserved with SHA-256 manifests.
6. Tom records human acceptance. Passing tests alone do not complete WP2.
7. Follow-up FU-1 (section 9) is closed. Added by Tom's direction in revision 6.

---

## 7. First coding task (authorized 2026-12-13)

`suppress_restarts` and `stop_writers` (WP2-1), with focused fail-closed tests against the existing fake Docker runner and no runtime execution. Authorization to write code is not acceptance of the result.

---

## 8. Post-freeze corrections

### PF-1 — A force-killed writer must not pass the writer stop

- **Approved**: Tom, 2026-12-14. Recorded from Tom's instruction; no signature.
- **Evidence basis**: `TOM-ADR0016-I5-M1-ISO-WP2-ACT-001`, one isolated real Docker run (`ISOLATED_WP2_ACTIONS_OBSERVED`). A synthetic writer that ignored `SIGTERM` received `SIGKILL` after 30 seconds and exited 137, and `stop_writers` returned successfully. Four other writers exited 0 on `SIGTERM`. Evidence is outside the repository, in `[private-archive]/wp2-actions-001/execution/`; `evidence/SHA256SUMS` has SHA-256 `34a3f8ee5413f2ec267c5ab994a9b7a2ef6f34577fefede004409e93917c9eb3`.
- **Correction**: after each writer stop, exit code 137 or `OOMKilled` refuses the stop. No further writer is stopped, Redis is not touched, nothing is retried or restored, and the lock records `INTERRUPTED_HUMAN_REVIEW_REQUIRED`.
- **Preserved record**: a `writer-termination` diagnostic in the authority evidence directory with service, container id, exit code, OOM flag, finish time, stop timeout and the Docker kill signals (`null` if unreadable). It is not an evidence kind and no migration step accepts it.
- **Limits**: enforced by the `stop_writers` action; the authority's writer guard still judges container state only. Other non-zero exit codes are not refused. At the time of PF-1 the corrected code had not been observed on real Docker. INT-002 (section 9) later observed clean writer stops with it, but no real Docker refusal of an unclean exit. The run above exercised the earlier code and says nothing about real application shutdown.

### PF-2 — Approved stop signals and quiescence before the agents stop

- **Approved**: Tom, 2026-12-14 (signal mapping, then repository implementation). Recorded from Tom's instruction; no signature.
- **Accepted integration evidence**: bounded real runs on isolated Docker with the accepted candidate. Accepting them is **not** WP2 acceptance. Each is kept in `[private-archive]/<run>/execution/evidence/`; the digest is of its `SHA256SUMS`.

| Run | Observed | `SHA256SUMS` SHA-256 |
| :-- | :-- | :-- |
| `wp2-shutdown-002` (SHUT-002) | Idle services. Orchestrator exit 0 on `SIGTERM`. Worker, research-agent and analysis-agent killed (137) on `SIGTERM`, exit 0 on `SIGINT`. `research-agent-2` not run | `473f14b40a3bdb5662fbbd159c7d60efcc82f8bd143b73f6fa8a59460246c7ab` |
| `wp2-quiescence-001` (QUI-001) | Quiet round accepted: `PROCEED` from a snapshot saved after the orchestrator stopped. The active round failed on a driver defect | `7339e7991c5b79ffacd38f7d79b12826c22fcfd3294e5f5398a4844f551e5f1e` |
| `wp2-quiescence-002` (QUI-002) | Claimed task: `REFUSE` with the sole reason `working`; two older snapshots rejected | `0df2da4e87693a7bc23f0a23c8813d5534a0e6910d430786b42e6c6a43db4d13` |

- **Signals** (stop order unchanged, 30 seconds each): orchestrator `SIGTERM`; worker, research-agent, research-agent-2 and analysis-agent `SIGINT`. Every writer must exit 0 and not be OOM-killed. This replaces PF-1's narrower rule (137 or OOM). Every termination, clean or not, is preserved as a `writer-termination` diagnostic.
- **Quiescence**: after restart suppression the orchestrator stops alone. The controller waits at most 10 minutes for Redis to write a snapshot on its own schedule in a later second than the stop, copies it through a read-only mount in a one-shot container with no network and no capabilities, loads the copy into a private Redis (`appendonly no`, unix socket only, tmpfs), and reads every `task.claim:*` and `task.status:*`. The authority records `quiescence_verified_at` only for a clean orchestrator stop, the matching snapshot and records with no `working` task and nothing unreadable or unknown. The agents stop only after that, and the writer evidence is refused without it.
- **Freshness**: the RDB `ctime` must be later than the second of the stop and within one second after the start of exactly one successful save that the server log shows starting after the stop.
- **Refusal**: no retry, restoration or recovery. Agents and Redis keep running, the orchestrator stays stopped, restarts stay suppressed, and the lock records `INTERRUPTED_HUMAN_REVIEW_REQUIRED`. Evidence is the `quiescence` envelope, or a `quiescence-refusal` diagnostic when nothing could be judged.
- **Access used**: the collector's existing root read of the Redis log through `/proc/<pid>/root`, and a read-only source-volume mount as the inventory probe uses. The recovery helper has no operation for this and was not changed. The one-shot Docker boundary gains one audited option, a tmpfs; no capability is added.
- **Limitations**:
  - The runs above exercised prototypes, which read the volume as root and loaded the copy from a bind mount. The implementation itself was observed later, in INT-002 (section 9).
  - A snapshot that the redis image cannot read without capabilities is refused. REAL-003 evidence shows a synthetic `dump.rdb` as `0644`; the pre-production file is unchecked.
  - Freshness depends on a scheduled save. In the observed stack the four running agents' heartbeats only narrowly exceed the 100-changes-in-300-seconds rule; without it the next rule is 3600 seconds, and the check refuses at 10 minutes.
  - The whole Redis log must fit the 1 MiB capture limit, as for the clean stop. A long-running stack may exceed it.
  - Agents keep consuming queue wake-ups while the orchestrator is down. Whether an unclaimed task that loses its wake-up is still recovered is unchecked.
  - The `KEYS` read runs on the private copy only; Tom approved this approach for a one-off check despite the ADR-0015 discovery restriction.
  - Timeout, unreadable-record and unclean-exit refusals are covered by tests only.

---

## 9. Controller-level integration evidence

Recorded from Tom's instruction (2026-12-14); no signature. Tom accepts INT-002 as successful **bounded** controller-level real integration evidence, with Copilot's advisory concurrence as Tom reports it. This is **not** WP2, M1, M2A, M2B or production acceptance. It is not the WP2-6 integration (sign-off 2), which also requires a real clean stop, an induced interruption, reopening, reconciliation and restoration. Accepted WP1 is not reopened.

Both attempts targeted the same isolated VM with candidate `20261209-3e916a199306-r48243252383`, a frozen copy of the working tree at HEAD `146f0fc65be37b203138a2064646aaa2c3c9ae16` (code digest `073cdfbd8650ec5155c71758dc282f0b9eb53277352717ed9cf372f18cb3a826`, the same in both), and one authorized attempt each. Evidence is outside the repository, in `[private-archive]/<run>/execution/`.

| Run | Authorization | `evidence/SHA256SUMS` SHA-256 | `SHA256SUMS-mac` SHA-256 |
| :-- | :-- | :-- | :-- |
| `wp2-integration-001` | `TOM-ADR0016-I5-M1-ISO-WP2-INT-001` | `d2a829edcfb1b7aa6a6510f5d96337a1b4fa76414eb00e904e05bae926c5e77a` (14 files) | `4d81a0b7e1d1b050c89540268b461ddfa3dee88a0f690a43649df9921a06d535` (20 files) |
| `wp2-integration-002` | `TOM-ADR0016-I5-M1-ISO-WP2-INT-002` | `b2eef0e4b514a72b38d96edab75b0aa0bfa142ede74206bae3d75644e9c3ee3f` (67 files) | `de96292041530052c3b5da8acb37f2bdb81024c344024efaf082d45232e7952e` (76 files) |

All listed files verified against these manifests.

### INT-001 — failed, authorization consumed

The throwaway driver passed the authorization ID as the authorization `holder`; the code requires `operator@host:operation`, so issuing the first record was refused. The controller was never constructed: no authorization record, lock, writer stop or inspection. **A driver defect; no controller defect was demonstrated.** No retry or cleanup was made; the stack it had started was retained.

### INT-002 — successful

Before the run, the grant's one extra mutation stopped the INT-001 orchestrator container to free port 8080 (exit 0). Two fresh six-service stacks then ran the repository controller.

| | Busy round | Idle round |
| :-- | :-- | :-- |
| Task state | One claimed and acknowledged, `working` | One completed, no claims |
| Outcome | Refused: `a task is still executing` | Quiescence accepted; deliberate halt before the Redis stop |
| Stops | Orchestrator only (`SIGTERM`, exit 0) | Orchestrator `SIGTERM`; worker, research-agent, research-agent-2, analysis-agent `SIGINT`; all exit 0, none OOM-killed |
| Left running | Four agents and Redis | Redis |
| Orchestrator stopped / inspected snapshot | 08:56:24 / 09:01:23 (an 08:56:22 snapshot was not used) | 09:06:32 / 09:11:29 (a 09:06:28 snapshot was not used) |
| Authorizations consumed | Migration and restart suppression | Migration and restart suppression |
| Lock | `MUTATION_STARTED` → `INTERRUPTED_HUMAN_REVIEW_REQUIRED`; quiescence and writers not marked verified | `MUTATION_STARTED` → quiescence verified → writers verified → `INTERRUPTED_HUMAN_REVIEW_REQUIRED` |

The inspection container, read before its start in both rounds, had no network, all capabilities dropped and none added, a read-only root filesystem, the source volume read-only as its only mount, the expected tmpfs at `/data`, and no new volume. It read `dump.rdb` (mode `0644`) and exited 0.

### Limitations of this evidence

- Redis shutdown, target creation, copy and verification were not exercised.
- Maintenance and external denial were synthetic observations, and the driver acted as the operator issuing the authorizations.
- The snapshot timeout and unreadable-record refusals were not exercised on real Docker; nor was refusal of an unclean writer exit with this code.
- The controller's refusal reason was not directly preserved in durable evidence (FU-1, implemented afterwards).
- The driver's Docker event capture was incomplete: the orchestrator stops are missing, probably rolled out of Docker's event buffer during the snapshot wait. The controller's `writer-termination` records hold the kill signals.

### FU-1 — Preserve the refusal reason (closed: accepted by Tom, 2026-12-14)

**Finding.** In the busy round the authority directory held the `quiescence` envelope, showing the `working` task, and a lock in `INTERRUPTED_HUMAN_REVIEW_REQUIRED`. Neither records why the authority refused, and the lock does not reference the refused envelope; the message is only in the driver's output. **Closure**: a refused quiescence judgment leaves its reason in durable authority evidence, with a passing regression test.

**Implementation** (authorized by Tom, 2026-12-14; repository only). When the authority refuses a quiescence observation, the controller preserves a `quiescence-refusal` diagnostic in the same authority evidence directory. It uses the existing diagnostic contract: no migration step accepts it, and no lock field, state, authorization or recovery behavior changed.

| Field | Content |
| :-- | :-- |
| Envelope | `migration_id`, collector digest, observation time |
| `reason` | The authority's refusal message |
| `evidence` | Name of the refused `quiescence` envelope |
| `working_task_ids` | Tasks that envelope shows as `working`; empty for other refusals |
| `interruption` | The lock's `state`, `interrupted_from`, `revision` and `updated_at` after the refusal |

The record covers any judgment refusal, not only a working task. The association is one way: the record names the lock revision, the lock does not name the record. If the record cannot be written, or the process dies before writing it, the lock is still interrupted and the reason is lost; the original refusal is raised unchanged.

**Verification.** `test_a_working_task_refusal_records_its_reason_for_this_migration` failed before the change (no record) and passes after it: reason, task, migration, interruption, and no stop beyond the orchestrator. The migration tests pass (209), and Ruff is clean. Not run on real Docker, and the code now differs from the copy INT-002 ran.

---

## 10. WP2-2 and WP2-3 implementation

**Implemented, not accepted.** Tom later approved the transition baseline and both stricter restoration rules (section 11). Authorized by Tom (2026-12-14) as one repository-only package; recorded from Tom's instruction, no signature. Sections 1 to 9 keep their accepted text. No Docker, Lima, host, migration or recovery execution took place.

### 10.1 Entry condition and boundary

The WP2-3 gate asks for approved transition definitions before code. Parts A and B of Tom's authorization are taken as those definitions and their approval; there was no separate definition document. **ADR assessment (Claude's; confirmed by Tom, D11)**: the change stays inside ADR-0016, design R1 section F and dispositions D1, D2 and D7, so no new ADR. No Docker capability was added: restoration uses the same `docker update --restart` as suppression, and reconciliation reuses the read-only inventory container.

### 10.2 Recovery session (WP2-3)

- **Authorization**: `recovery-session`, single use, bound to `migration_id`, candidate, manifest, source, policy and the current `lock_revision`.
- **Reopening**: only a readable, interrupted lock, under the single-updater guard. State and `interrupted_from` are unchanged; the lock gains a revision, the authorization id and evidence digests.
- **Reconciliation**: the lock against a fresh `recovery-observation` (boot time, six old containers, source volume and attachers, target volume and containers) and, where a source baseline was recorded, a fresh source inventory.
- **Classes**: as section 2.3. B to D are eligible for review only when proven; A is reported only; E, F and G are refused. F is a target writer service that is no longer `created`. G is a host boot at or after lock creation.
- **Records**: `recovery-record` entries for reopened, reconciled (class, eligibility, every refusal reason) and refused. Each states that human review is required and that nothing is authorized. No migration step accepts them. A refusal ends the session.

### 10.3 Restart-policy restoration (WP2-2)

- **Authorization**: `restart-restoration`, separate, single use, bound to the lock revision left by reconciliation. It is issued while the reconciling process is still running.
- **Precondition** (from a new observation): an eligible reconciliation in the same session; recorded policies and container ids; the same six containers; no unexplained policy; the target shown not running and unattached; no reboot.
- **Action**: one `docker update --restart` per container by id, with readback and a `restart-restoration` outcome record each. The target is checked again before each. The first failure stops the rest; nothing is retried or undone. A final observation verifies all six and that nothing was started.
- **Never**: starts or stops a container, restarts the old stack, or touches the target.

### 10.4 Choices made in implementation

Each is stricter than the accepted text requires; Tom may relax it.

- Restoration requires class B, C or D. The accepted gate requires only that the target is not running.
- A recorded `on-failure` policy is refused, because its retry count was not recorded. The repository Compose file uses only `unless-stopped`.
- Class D requires every target container to be `created`.

### 10.5 Changes to existing behavior

- Suppression now records the six container ids in the lock (`original_container_ids`) and refuses if the containers differ from them.
- The `original-restart-policies` payload carries id and policy per service. Evidence kinds gain `recovery-observation`.

### 10.6 Verification

| Check | Result |
| :-- | :-- |
| New recovery tests (`tests/test_issue_adr0016_increment5_migration_recovery.py`) | Every section 2.3 row, authorization mismatch and reuse, interruption during reopening, refusals and partial restoration |
| Migration tests | 246 passed |
| Full repository suite | 4825 passed, 1 skipped, 286 deselected |
| Ruff and whitespace | Clean |

One defect found on review and corrected with a regression test: a mover container left on the target would have been judged class F instead of C.

### 10.7 Limitations

- Nothing here has run on real Docker. That `docker update --restart` starts nothing remains TO PROVE (WP2-6). *(Since observed: section 11.)*
- **Recovery needs the same tool bytes as the migration**: the lock's policy pins the collector digest. After any change to the collector, Docker boundary, snapshot or probe code, an existing interrupted migration cannot be reconciled by the new code.
- Locks written before this change lack `original_container_ids` and are refused as unreadable, including those retained from INT-002.
- There is no command-line entry point. A driver must hold the recovery process while the restoration authorization is issued.
- A restored `always` or `unless-stopped` policy has reboot behavior that stays with M3.
- Recovery writes are not fault-injected at each write step (WP2-5 sign-off 2). *(Since added: section 13.)*

---

## 11. Accepted recovery integration evidence (REC-001, REC-002)

**Human accepted** by Tom (2026-12-14) as bounded real integration evidence; recorded from Tom's instruction, no signature. This is **not** WP2 or M1 acceptance. Before these runs Tom approved the WP2-2 and WP2-3 transition baseline and both stricter restoration rules of section 10.4.

Both ran on the isolated VM (Docker Engine 29.1.3), in one isolated recovery stack, candidate `20261209-3e916a199306-r48243252383`, under one package:

| Identity | SHA-256 |
| :-- | :-- |
| Code copy (62 files) | `a35d6cd284c0a8371381a2bac04fa7de918e267d703263b410fdb0c3c014246c` |
| Collector tool digest | `bc2aeb1187dab114bbd9375d2fe6cfbd0684a12e1c6f7853d3446fbe2bfa7ec3` |
| Driver | `692affbad93e0ba16a70f41d65fc2bf8159aa445b14e93f5b2d1fbcce75809dc` |
| Package `SHA256SUMS` | `5665cc1d3d5704a8b694c0c57fb86d5cf5f0bc57d10a99d11836a07dee310645` |

Maintenance, external denial, operator and credentials were synthetic.

### 11.1 Phase 1: `TOM-ADR0016-I5-M1-ISO-WP2-REC-001`

- Stack creation, suppression (six `restart=no`), orchestrator and four agent stops and a clean Redis stop, all exit 0.
- The controller process was killed with `SIGKILL` at target volume creation. No target resource was created.
- Reopened under its own `recovery-session` authorization and reconciled to **class B**, eligible for review, no refusals. Nothing restored.
- Lock at the end: revision 10, SHA-256 `2d95013bd2112b28e1e8e9ff1c233c256dd780b7f91f6f7284bdeee422d0bfa5`.
- Manifests: `execution/evidence/SHA256SUMS` `fa302db7f42e965e7f0a3e1a9feb55dd7fd6b02a4a90739b81e4af25f1a7aa3b` (56 files); `execution/SHA256SUMS-mac` `a7b5afafb7fd2b4b8ca61727f42166c6f720e3793fe0a579969ad582d0796386` (70 files).
- A first invocation failed in argument parsing (operator shell error) before any check; it was recorded, and Tom authorized one continuation.

### 11.2 Phase 2: `TOM-ADR0016-I5-M1-ISO-WP2-REC-002`

- Same lock, verified by SHA-256; no reboot. A new `recovery-session` authorization, then fresh reconciliation: **class B** again, no refusals.
- A separate `restart-restoration` authorization, bound to revision 13, was issued and consumed only after that finding.
- Six `docker update --restart unless-stopped`, each read back. IDs, start times, finish times and restart counts unchanged.
- **No old-stack container started.** The only `start` event was the temporary read-only inventory container.
- Lock at the end: revision 15, SHA-256 `10e8608edd06ef3893c569881a35aa8a55a9bf226f44b547dbeec5d2988291d4`.
- Manifests: `evidence-restore/SHA256SUMS` `500b9a786ede0bad12917525b07acb478b64056483d83bce79c6058b990f4f80` (59 files); `execution-phase2/SHA256SUMS-mac` `71b55a89ab555748c3629a9281eea3890b30dcfcb65e4ed71b414e48609b7c34` (69 files).

Evidence is kept outside the repository in `[private-archive]/wp2-recovery-001/`. All manifests above verified again for this revision.

### 11.3 Limitations

- Tom approved Phase 2 before its fresh reconciliation existed; the driver could not pause between the two.
- Reboot and daemon-restart behavior of restored policies is not tested (M3).
- Lock revisions 1, 8 and 11 were not captured as separate snapshots.
- File modes and owners were not audited during the runs; they were audited afterwards (13.1).

---

## 12. WP2-4 findings

### 12.1 Maintenance mechanism: **not established**

Contract section 10 requires a real maintenance page or ingress isolation identified by M0-I. M0-I is `REVIEW REQUIRED`: no mechanism found and no external `POST /api/tasks` denial tested. Increment 4 deliberately selects none. Design R1 section G states requirements only.

### 12.2 Tunnel configuration source: **observed in part, not yet confirmed**

**Operator observation** (Tom, read-only dashboard inspection, reported 2026-12-14; Claude has no access and did not verify it):

- The `target-host` tunnel is healthy, with one active connector and **no published routes**.
- A second tunnel is healthy, and `agents-dev.tinyrobotlab.com` is currently published through **that** tunnel.
- So `agents-dev` is **not** routed through `target-host`. Moving the route needs its own authorization.

Tunnel names, other than the host name, are left out under WP2-4 sign-off 6.

**Also known**: `compose.yaml` defines a token-based `cloudflared` service; `target-host` runs `cloudflared` as a host service (M0-I1; loopback `:8080` listening). The M0-I1 label `token_or_service_managed` only meant that `config.yml` was absent.

**Not established**: a statement confirming the authoritative configuration source and each tunnel's management type; that the one connector is the host's `cloudflared` service; which origin serves `agents-dev` today.

### 12.3 Existing evidence contracts

- **Intake**: a `maintenance` envelope from the pinned collector digest, for this `migration_id`, within the policy's maximum age, with `maintenance_state = maintenance-active-verified` and `external_denial_verified = true`. Checked once, at lock creation. It does not say who observed, or from where.
- **Producer**: none. The collector takes a caller-supplied function.
- **Lifecycle**: `validate_maintenance_transition` in `candidate_production_guards.py` (host-neutral, Increment 4) is not used by the migration.
- **`.env` binding**: target creation passes an explicit `--project-name` and `--env-file`. No written design was found to review.

### 12.4 Sign-off status

| # | Sign-off | Status |
| :-- | :-- | :-- |
| 1 | Reviewed intake contract | Corrected in revision 14 (14.3); awaits Tom's confirmation |
| 2 | Reviewed activation and denial procedure | Corrected in revision 14 (14.4); awaits Tom's confirmation |
| 3 | Restart suppression and `.env` binding designs reviewed | Met: suppression accepted with design R1 (D6); `.env` binding (14.7) accepted (D13, D17) |
| 4 | Operator confirmed tunnel source | Open: observations in 12.2 and 14.2; management types not confirmed |
| 5 | Refusal of absent, partial or unverified evidence | Tests added in revision 9 |
| 6 | No tunnel ID, token, origin or internal route in the repository | Pattern scan for tokens and tunnel hostnames: none. The documented loopback `:8080` origin form and public hostnames are present |

Nothing was implemented and no live switching exists. Section 14 records the later direction.

---

## 13. WP2-5 verification

Tests added; no production code changed. No safety defect was found.

| Sign-off | Evidence | Status |
| :-- | :-- | :-- |
| 1. Legal accepted, illegal refused | Existing workflow and recovery tests; new tests for out-of-order migration steps and recovery steps | Met |
| 2. A fault at each write step fails closed | New test fails every `fsync` in turn: 82 in migration through target start, 46 in reopen, reconcile and restore. Success is never reported, no further Docker change follows, the lock stays refused or interrupted | Met: accepted as sufficient, with the limitations in 13.2 (D16) |
| 3. Never inside the repository; mode and owner audited in the WP2-6 run | Real runs kept state under `/var/lib`; every read enforces owner and 0600/0700; audited afterwards (13.1) | Met: audit accepted (D8). It was made after the runs, not during them |
| 4. Initial-creation limitation accepted | D4 | Met |

- A deliberately swallowed outcome-record error made the `fsync` test fail; the code was restored byte for byte.
- **Observed behavior**: a fault before the lock exists, or on an authorization's consumption marker, leaves nothing behind and that authorization still usable by a later manual run. No Docker change and no automatic action follows.
- The code refuses the production and recovery-helper directories as a state root, not a repository path. The final path is U8 (M2A).
- Partial restoration and evidence-write failures stop at the first failure; nothing is retried or undone.
- Migration tests at revision 9: 258 passed. Later revisions: 305 passed, sweeps included. Ruff and whitespace checks clean.

### 13.1 Permission audit (authorized by Tom, 2026-12-14)

One read-only listing on the isolated VM at 2026-12-15T00:04:05Z, after both runs. Metadata only, plus the lock's SHA-256.

- Lock: `10e8608edd06ef3893c569881a35aa8a55a9bf226f44b547dbeec5d2988291d4` (revision 15, so both phases' records).
- `authority-reca` and its `authorizations`, `consumed` and `evidence` directories: `0700 root:root`. Lock and guard, 5 authorizations, 5 consumption markers and 36 evidence files: `0600 root:root`.
- Exported `evidence` (57 files) and `evidence-restore` (60 files): directories `0700`, files `0600`, `root:root`.
- Parents: `/`, `/var`, `/var/lib` are `0755 root:root`; the two exercise directories are `0700 root:root`.
- No second hard link and no ACL marker. No unexpected permission.
- Listing: `[private-archive]/wp2-recovery-001/permission-audit/listing.txt`, SHA-256 `f28679bc2f8671f2d1d4facf2cf1f39bb3a06b86f39570668d4ff98998c1cb11`.

### 13.2 Sign-off 2: what is and is not shown

The criterion reads: "A fault at each write step fails closed: no second run and no automatic action."

- **Shown**: every `fsync` in turn fails closed with no automatic action and no further Docker change. A lock write failing at `os.replace` is covered by one test.
- **Not injected**: `os.open`, `os.write` and `os.replace` at each individual write.
- **"No second run"**: holds once a lock exists. A fault before the lock exists, or on an authorization's consumption marker, leaves that authorization usable by a later **manual** run, with nothing changed on Docker.

**Disposition (D16)**: Tom accepts this verification as sufficient for sign-off 2. Both limitations stand: the three calls above are not injected at each write, and an untouched authorization can be used by a later manual run.

---

## 14. WP2-4 operational contracts

**Design direction approved by Tom (2026-12-14)**: Cloudflare edge maintenance control; the Cloudflare dashboard as the *candidate* tunnel authority, pending verification; the Mac as independent observer; human-controlled activation; fresh evidence before authorization. Sections 14.1 to 14.5 are **proposed**. Copilot reviewed 14.3, 14.4, 14.6 and 14.7 at revision 13; its review is advisory (reported by Tom). Revision 14 corrects 14.3, 14.4 and 14.6; Tom has not yet confirmed the corrected text. Nothing was deployed, activated or changed.

### 14.1 Maintenance rule

The orchestrator is the only service publishing a port (`127.0.0.1:8080`). Its externally reachable mutations are 11 `POST` routes:

| Route | Credential |
| :-- | :-- |
| `/api/tasks` | **None** |
| `/api/tasks/claim` | Runtime bearer |
| `/api/assignments/{assignment_id}/acknowledge` | Runtime bearer |
| `/api/tasks/{task_id}/artifacts`, `/delegations`, `/delegation-waves`, `/completion`, `/evaluate-expiry`, `/resolve-expired-claim` | Runtime bearer |
| `/api/tasks/{task_id}/waves/{wave_id}/evaluate-timeout`, `/cancel` | Runtime bearer |

Other routes are `GET`. A source search of their read methods found no Redis write; this is not a runtime test. Contract section 10 names only `POST /api/tasks`; the rule below is wider.

Proposed rule, first in order, action **Block**:

```
(http.host eq "agents-dev.tinyrobotlab.com" and not http.request.method in {"GET" "HEAD"})
```

- It covers current and future mutating routes without listing paths.
- Reads stay available while the application runs. It is not a maintenance page.
- A custom status or body needs a Pro plan or higher; the Free plan allows 5 custom rules.
- **Today** `agents-dev` is published through a tunnel that is not `target-host` (12.2). The rule acts on the hostname whatever the tunnel, so enabling it now would block the service published there.
- **It does not cover**: another hostname routed to the same origin; host loopback access; a skip rule or IP allow rule that bypasses custom rules. All three must be checked before use.

### 14.2 Tunnel authority: what remains to confirm

**Dashboard observations** (verified by Tom, read-only; not verified by Claude): the `target-host` tunnel is healthy, has one active connector and no published routes; another tunnel is healthy and currently publishes `agents-dev.tinyrobotlab.com`. **Neither tunnel's management type is confirmed**, so neither is claimed to be dashboard managed.

To close sign-off 4 the operator states, for the `target-host` tunnel and for the one publishing `agents-dev`:

1. whether the Cloudflare dashboard is the authoritative configuration source (dashboard managed, not locally managed);
2. the result: confirmed, or the other source.

Before live use (PRE-M2B), also: the connector is the host's `cloudflared` service, checked without printing `ExecStart`, the environment or process arguments; every hostname that reaches the host's origin; and the origin form. Keep IDs, tokens and internal routes out of the repository.

### 14.3 Observer and evidence intake

- **Observer**: the Mac, outside the host under test, through public DNS with no local override. Every response must show `cf-ray`.
- **Target binding (precondition)**: an observation counts only if, at that time, the hostname's published route is on the tunnel of the host under test. A probe that could have reached another origin is never evidence for the target. Binding comes from the dashboard route, read and recorded with each observation, not from probe responses: `cf-ray`, 422 and 200 show that *some* application answered, not *which*, and a blocked request reaches no origin. Today the route is elsewhere, so probing `agents-dev` says nothing about `target-host`.
- **Probes**, none of which can create a task:

| Probe | Before activation | During maintenance |
| :-- | :-- | :-- |
| `POST /api/tasks`, body `{}` | 422 from the application | Edge block (403 expected) |
| `POST /api/tasks/claim`, body `{}`, no credential | 401 | Edge block |
| `PUT /api/tasks`, body `{}` | 405 | Edge block |
| `GET /health` (control) | 200 | 200 while the application runs |

- The "Before activation" column is a baseline for the target only when the route already reaches it. A baseline from another origin is discarded as evidence.
- A valid prompt is never sent.
- **Record** (kept outside the repository, with its SHA-256): UTC time, the published route and its tunnel, hostname, method, path, status, `cf-ray` and body SHA-256 per probe; rule expression, action, enabled state, order and last-modified time; tunnel management type.
- **Two observations**: one Tom reviews before issuing the migration authorization; a second after issuance and before lock creation. The code requires the second: `observed_at` not before `issued_at`, not in the future, no older than the policy's `max_age_seconds`.
- **Maximum age (D12)**: five minutes. The migration authorization sets `max_age_seconds` to at most `300`. The policy has one value, so it applies to all evidence; the code accepts larger values, so this limit is checked by the approver.
- **Expiry**: at `observed_at` plus `max_age_seconds` (at most 300 seconds), or at once on any rule, tunnel or route change.
- **Intake**: after Tom accepts the record, a `maintenance` envelope is written on the target by uid 0, mode 0600, for this `migration_id`, carrying the policy's approved `maintenance` collector digest, with `observed_at` equal to the probe time, never the transcription time.
- **Two different digests**:

| | Approved collector implementation digest | External observation record SHA-256 |
| :-- | :-- | :-- |
| Identifies | The reviewed code that produces the `maintenance` envelope | The bytes of one Mac-side record |
| Set | In the policy (`evidence.collectors.maintenance`), before authorization | When each record is saved |
| Checked by | The migration code, against the envelope's `collector_sha256` | A person; the envelope has no field for it |

- **No approved implementation exists**, so no live value of the collector digest exists yet. A record's SHA-256 must never be used in its place. Naming the implementation and its digest is required before live use (PRE-M2B); until then no live `maintenance` envelope is valid.
- **Limitations**: no intake tool exists (PRE-M2B). The link from envelope to record is procedural. One observer sees one edge location. Clock skew between Mac and target must be checked.

### 14.4 Activation and denial procedure

Two different things, never to be confused:

- **Protection**: the rule is enabled, so mutating requests to the hostname are blocked whatever origin it points to. This may happen before route movement, and must if the route has to move. It proves nothing about the host under test.
- **Verification**: external denial observed while the route reaches the host under test (target binding, 14.3). Only this is evidence.

The four states of contract section 10 are checkpoints of this written procedure. They are not implemented as states.

| Step | Checkpoint | Action |
| :-- | :-- | :-- |
| 1 | `normal` | Rule disabled. Confirm 14.2 and the three bypass checks in 14.1. Take the baseline probes only if the route already reaches the host under test |
| 2 | `maintenance-requested` | Tom enables the rule by hand. Protection only; this also blocks whatever application the hostname publishes now |
| 3 | `maintenance-requested` | If the route is not on the host under test, move it **only while the rule is enabled**, under its own authorization. The move is not part of this procedure |
| 4 | `maintenance-requested` | Confirm the target binding on the dashboard and record it. No earlier probe counts for this host |
| 5 | `maintenance-active-verified` | Probe until every mutating probe is blocked in two rounds at least 60 seconds apart; `POST` responses are the proof, cached `GET` responses are not. This is the pre-authorization observation; Tom accepts its record |
| 6 | `mutation-permitted` | Tom issues the migration authorization; the post-authorization observation is made and entered (14.3). Reached only when `begin` accepts that envelope and creates the lock |

- Any unblocked probe, unexpected response, route change or partial change: stop, **leave the rule enabled**, authorize nothing, and return to `maintenance-requested`.
- No migration step disables the rule. Removal is M2C, under its own authorization, then verified from outside.
- The code checks only that the envelope states `maintenance-active-verified` with external denial verified. Re-checking during cutover is not implemented (PRE-M2B).

### 14.5 `.env` binding

*State before the correction of 14.6.*

From contract sections 5 and 11 (items 1 and 11), M0-C and the current code. The host's protected `.env`, `current/generation.json` and secret leaves are reused unchanged, and no secret is rotated.

| Property | Current behavior |
| :-- | :-- |
| Candidate identity | Enforced: candidate, manifest, Compose and Redis image checked before create and before start |
| Project name | Enforced: explicit `--project-name autonomous-agent-lab` |
| Shell substitution | Prevented: Docker runs with only locale, `PATH` and `HOME` |
| Secret root | Explicit; bind mount sources must match. Checked **after** the target is created, before any copy |
| Redis substitutions | Only `TINY_AGENT_LAB_REDIS_SECRET_ROOT`, required with no default |
| Confidentiality | The migration never reads the file; errors name only the subcommand; inspection excludes environments |
| `.env` path | Only checked to be absolute |

**Not enforced**:

1. File type, owner, mode and link count of `.env`. The recovery helper checks these; the migration does not use those checks.
2. Environment identity. No digest of `.env` is in the authorization or lock. Another file with the same secret root is accepted, and the file may change between create and start.
3. Strict parsing. Parsing is left to Compose.
4. Silent substitution for the application services: the release Compose has 31 variable names with defaults. The migration starts only Redis, so this applies at application start (M2C).

Proposed correction, **needing Tom's decision** because it changes the lock contract: check the file with the existing strict reader, record its SHA-256 in the lock before target creation, and refuse a change before start.

### 14.6 `.env` correction (approved by Tom, 2026-12-14; partly historical)

*Section 14.7 governs the durable `.env` binding. Text marked **Historical** below describes the implementation before 14.7 and no longer applies. The trust, parsing and default rules still apply.*

**Historical** (checkpoints; see 14.7): Repository only. New module `scripts/candidate_preprod_migration_env.py`, used by the target runtime when it is built (before anything changes), before and after `compose create`, and before `docker start`.

| Property | Behavior now |
| :-- | :-- |
| Trust | Regular single-link file, mode exactly 0600, stated uid and gid, no group or world writable ancestor, no symlink |
| Identity | SHA-256 must equal the approved digest; any change refuses. **Historical**: the digest was supplied by the operator; it now comes from the policy and lock |
| Parsing | The recovery helper's strict parser and credential-group check; values Compose would rewrite are refused (interpolation, double quotes, open quotes, inline comments, padding); `COMPOSE_*` and `DOCKER_*` keys refused |
| Defaults | Every substitution, nested ones included, is set in the file or named in an accepted-defaults set. A nested default is examined only when the variable around it is unset. **Historical**: the set was supplied by the operator |
| Secrets | No value is logged or recorded; errors name only variables. **Historical**: "no digest is recorded"; the digest is now in the authorization and lock |

The frozen candidate's release Compose parses completely: 67 references, 31 names with defaults.

**Limitations**: **Historical**: the digest and the accepted defaults are not in the authorization or the lock. Still true: a file changed and changed back between a check and Compose's own read is not detected; the pre-production `.env` has not been checked against these rules; no real Docker run has exercised this code. The tool digest is unchanged, so existing locks stay recoverable.

**Verification** (**Historical** counts): 37 new tests; 295 migration tests; full suite 4874 passed, 1 skipped, 286 deselected; Ruff and whitespace clean.

**Historical**: lock-contract decision, then open. Option B was approved and implemented (14.7).

| Option | Change | Existing locks |
| :-- | :-- | :-- |
| A | New lock and authorization fields, new schema version | Unreadable unless both versions are read |
| B (recommended) | `env_sha256` and `accepted_defaults` in the policy's `target`, optional when reading, required to begin a migration | Stay readable. The policy is already in the authorization, copied to the lock and hashed |
| C | None; keep the operator-supplied values | Unaffected; no durable record of the approved file |

### 14.7 Durable `.env` binding (option B, approved by Tom, 2026-12-14)

*Implementation accepted subject to final review (D13). Checking the real `target-host` file is deferred to the M2A preflight (D14).*

A bounded extension of the policy contract: `env_sha256` and `accepted_defaults` in the policy's `target`. No new lock field, schema version, evidence kind or authorization action.

- **Required to begin**: `begin` refuses a policy without them, and verifies the real file (digest, trust, parsing, defaults, approved Compose bytes) before the lock exists. A refusal leaves the authorization unused and changes nothing.
- **Durable**: the policy is in the authorization, copied into the lock and covered by `policy_sha256`.
- **Checkpoints**: before the lock, before and after `compose create`, and before the Redis start. After the lock, the values come from the lock, not from the operator. A refusal interrupts the migration.
- **Malformed**: one field without the other, a null, a bad digest, or a repeated or invalid name is refused.
- **Older locks**: still readable and recoverable under unchanged eligibility and authorization rules. They carry no binding and none is inferred.
- **Recorded**: the digest and the accepted variable names, in the mode 0600 authorization and lock. No value. The digest is of a secret-bearing file; leave it out of public evidence.

**Compatibility**: the current reader opens the retained REC-001 and REC-002 locks (revisions 10 and 15) and reports no binding. The INT-002 locks remain unreadable for the earlier reason in 10.7. The collector tool digest is unchanged.

**Verification**: 305 migration tests passed; full suite 4884 passed, 1 skipped, 286 deselected; Ruff and whitespace clean. No real Docker run has exercised this code, and the pre-production `.env` has not been checked against it. A file changed and changed back between a check and Compose's own read is still not detected.

---

## 15. Gate assessment

*As of revision 14. Superseded by the acceptance in section 17.*

Assessment only. **WP2 is not accepted.**

### 15.1 Three separate things

| | What it covers | State |
| :-- | :-- | :-- |
| Operational design | Contracts in 14.3, 14.4, 14.6, 14.7 | 14.7 accepted; corrected 14.3 and 14.4 await confirmation |
| Real integration evidence | Isolated VM only: INT-002, REC-001, REC-002, with synthetic maintenance | Accepted within that scope |
| Live execution | Any use on `target-host`: route move, rule activation, `.env` check, migration | **Not authorized** |

### 15.2 Gates against the frozen sign-offs

| Gate | Sign-offs met | Not met | Assessment |
| :-- | :-- | :-- | :-- |
| WP2-1 | 1 to 7 | None | Met. Sign-off 6 rests on tests, which is all it asks |
| WP2-2 | 1 to 5; 3 observed in REC-002 | None | Met |
| WP2-3 | 1 to 5; entry condition by disposition (D15) | None | Met |
| WP2-4 | 3, 5, 6 | 1, 2 (confirmation), 4 (operator) | **Open** |
| WP2-5 | 1 to 4; 2 with recorded limitations (D16), 3 by later audit (D8) | None | Met |
| WP2-6 | 1, 2 (D9, D10), 3, 4 | 5 (acceptance) | Open until Tom records acceptance |

- **Maintenance mechanism**, to be named before WP2-4 sign-off: the Cloudflare edge control of 14.1 (approved direction; not deployed).
- **Age of the real evidence**: the INT and REC runs predate the `.env` changes to the authority, controller, guards and target code. No frozen sign-off requires a new run; no real Docker run has exercised those changes. The suppression, stop, collector and Docker boundary files are unchanged.
- **Completion rule (section 6)**: rules 2, 3, 4, 5 and 7 are met. Rule 1 is not, because of WP2-4; rule 6 is Tom's acceptance.

### 15.3 Unresolved acceptance requirements

1. **WP2-4 sign-offs 1 and 2**: Tom confirms the corrected 14.3 and 14.4, with the rule in 14.1 that they rely on.
2. **WP2-4 sign-off 4**: Tom confirms the authoritative tunnel configuration source, including each tunnel's management type (14.2).
3. **WP2-6 sign-off 5**: Tom records acceptance, after 1 and 2.

**Recommendation**: do not accept yet.

### 15.4 Carried forward, not WP2 blockers

| Gate | Item |
| :-- | :-- |
| PRE-M2A | Read-only check of the real `.env` against 14.6 and 14.7, before any mutation (D14) |
| PRE-M2B | Separately authorized route move; connector and bypass checks (14.2); an intake tool and the approved `maintenance` collector digest; maintenance re-check through cutover; live denial proof; a driver that supplies the new policy fields |

---

## 16. Human dispositions (Tom, 2026-12-14)

Recorded from Tom's instruction; no signature.

| ID | Disposition |
| :-- | :-- |
| D8 | The post-run permission audit satisfies WP2-5 sign-off 3, with its timing documented |
| D9 | REC-001 and REC-002 together are the representative WP2-6 recovery integration |
| D10 | The combined setup and execution grant is accepted as an exception **for that isolated exercise only**. It does not extend to live migration |
| D11 | No additional ADR was required for the approved recovery implementation |
| D12 | External maintenance-denial observations are at most five minutes old |
| D13 | The option B durable `.env` binding is accepted, subject to final review |
| D14 | Validation of the real `target-host` `.env` is deferred to a separately authorized M2A preflight, before any mutation |
| D15 | The recovery transition-definition timing deviation (WP2-3 entry condition) is accepted **for this WP2 package only**. No additional recovery ADR is required |
| D16 | The existing write-failure verification is sufficient for WP2-5 sign-off 2, with its limitations recorded (13.2) |
| D17 | Contract corrections directed after Copilot's review: 14.3 (two digests), 14.4 (protection before route movement, verification after), 14.6 (superseded text marked historical); the option B contract of 14.7 is preserved |

---

## 17. Formal human acceptance of WP2 (Tom, 2026-12-14)

Recorded from Tom's instruction; no signature.

### 17.1 Acceptance statement

> Tom formally accepts M1 WP2 in its entirety. All six WP2 acceptance gates are human accepted: WP2-1 restart suppression and writer shutdown; WP2-2 restart-policy restoration; WP2-3 recovery-session reopening and eligibility; WP2-4 maintenance, external-denial and `.env` contracts; WP2-5 durable authority and fail-closed behavior; WP2-6 representative real integration and evidence. This acceptance is based on the approved Revision 14 contracts, accepted real integration evidence, and Tom's final human decision.

This completes rule 6 of section 6 and closes the open items of section 15.3, including confirmation of the corrected 14.3 and 14.4 with the rule of 14.1, and final review of 14.7 (D13). It is **not** M1 acceptance and authorizes no execution.

### 17.2 Dispositions

| ID | Disposition |
| :-- | :-- |
| D18 | WP2 and its six gates are accepted |
| D19 | The Cloudflare dashboard is the authoritative configuration source for published routes (WP2-4 sign-off 4) |
| D20 | Current routing remains unchanged, and no live maintenance switching is authorized |

Already recorded and part of this acceptance: maintenance evidence at most five minutes old (D12); the option B durable `.env` binding (D13, 14.7); verification of the real `.env` deferred to a separately authorized M2A preflight (D14).

### 17.3 Supporting integration evidence

All on the isolated VM, kept outside the repository in `[private-archive]/`, with synthetic maintenance, operator and credentials. Every manifest below was verified again for this revision with no mismatch.

| Run | Authorization | Manifest | SHA-256 |
| :-- | :-- | :-- | :-- |
| INT-002 (section 9) | `TOM-ADR0016-I5-M1-ISO-WP2-INT-002` | `wp2-integration-002/execution/evidence/SHA256SUMS` | `b2eef0e4b514a72b38d96edab75b0aa0bfa142ede74206bae3d75644e9c3ee3f` |
| INT-002 | same | `wp2-integration-002/execution/SHA256SUMS-mac` | `de96292041530052c3b5da8acb37f2bdb81024c344024efaf082d45232e7952e` |
| REC-001 (11.1) | `TOM-ADR0016-I5-M1-ISO-WP2-REC-001` | `wp2-recovery-001/execution/evidence/SHA256SUMS` | `fa302db7f42e965e7f0a3e1a9feb55dd7fd6b02a4a90739b81e4af25f1a7aa3b` |
| REC-001 | same | `wp2-recovery-001/execution/SHA256SUMS-mac` | `a7b5afafb7fd2b4b8ca61727f42166c6f720e3793fe0a579969ad582d0796386` |
| REC-002 (11.2) | `TOM-ADR0016-I5-M1-ISO-WP2-REC-002` | `wp2-recovery-001/execution-phase2/evidence-restore/SHA256SUMS` | `500b9a786ede0bad12917525b07acb478b64056483d83bce79c6058b990f4f80` |
| REC-002 | same | `wp2-recovery-001/execution-phase2/SHA256SUMS-mac` | `71b55a89ab555748c3629a9281eea3890b30dcfcb65e4ed71b414e48609b7c34` |

Test evidence: 305 migration tests; full suite 4884 passed, 1 skipped, 286 deselected (14.7). The INT-001 failure stays recorded in section 9.

### 17.4 Accepted deviations and limitations

**Deviations**: transition definitions recorded after code, for this package only (D15); representative recovery run split across REC-001 and REC-002 (D9); one setup and execution grant, for that isolated exercise only (D10); permission audit made after the runs (D8); Phase 2 approved before its fresh reconciliation existed (11.3).

**Limitations**:
- Write faults: `fsync` injected at every write; `os.open`, `os.write` and `os.replace` not at each; an untouched authorization can be used by a later manual run (13.2).
- No real Docker run has exercised the `.env` code, and the real `.env` is unchecked (14.7).
- A file changed and changed back between a check and Compose's own read is not detected.
- No maintenance intake tool or approved collector implementation digest exists; no live `maintenance` envelope is valid yet (14.3).
- Reboot and daemon-restart behavior is untested (M3).
- The INT-002 locks are not readable by the current code (10.7).
- Per-tunnel management type and connector identity are not separately recorded (12.2, 14.2).
- No external denial has been observed live; the rule of 14.1 is not deployed.
