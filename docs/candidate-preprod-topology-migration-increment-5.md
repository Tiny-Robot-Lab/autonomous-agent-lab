# Pre-Production Topology Migration Architecture and M0 Evidence Contract (ADR-0016 Increment 5)

> **Historical status note (2026-12-23).** The "Proposed" status and authorization boundary below describe the time this contract was written. ADR-0016 Increment 5 was later accepted and closed; see the [M3 closure record](review/adr-0016-m3-closure-record.md). This note authorizes nothing and carries no authorization to any candidate.

- **Status**: Proposed Increment 5 topology-migration amendment
- **Governing ADR**: [ADR-0016](adr/0016-build-once-multi-platform-artifact-promotion-and-human-governed-deployment.md)
- **Governance note**: This document is not a new ADR and is not Increment 6.
- **Human decision recorded**: The human maintainer formally selected topology **Option 1** — preserve the accepted repository topology (`autonomous-agent-lab`) and later migrate the historical live pre-production deployment to match it, without altering Increment 4 or Increment 5 topology constants.
- **Authorization boundary**: This document defines architecture and read-only evidence requirements only. It **does not authorize** M0 execution, operational command execution, migration tooling implementation, live migration, helper installation, Checkpoint 4B, or production activity. All mutation remains separately human-gated.

---

## 1. Purpose and Scope

Read-only pre-installation inspection established that the live pre-production deployment matches the accepted Candidate Bundle, release Compose contract, Linux ARM64 OCI image digests, and authoritative `generation.json` Redis secret-root contract, but runs under a historical Compose project naming prefix (`old project`) that differs from the single governed repository topology (`autonomous-agent-lab`).

Because the persistent Increment 5 recovery helper enforces `autonomous-agent-lab` fail-closed, the live deployment must converge onto the repository-authoritative topology before helper installation, privilege hardening, and Checkpoint 4B can proceed.

This document establishes:

- the architecture envelope and non-negotiable invariants for a future governed topology migration;
- the status of candidate Redis state-transfer strategies without prematurely selecting a winner;
- target-volume adoption, migration-tooling authority, migration-lock, maintenance/ingress, cutover, rollback, and verification contracts;
- the complete read-only **M0** evidence contract (`M0-A` through `M0-L`) and command-review gate required before designing or building any migration tooling.

---

## 2. Formal Topology Decision

The human maintainer selected **Option 1**:

1. Keep Increment 4 and Increment 5 repository topology constants (`autonomous-agent-lab`, `autonomous-agent-lab_redis_data`, `autonomous-agent-lab-redis-1`, `autonomous-agent-lab_agent_net`) unchanged as the single authoritative contract.
2. Design a separately governed, human-gated migration of the live pre-production deployment from the historical naming prefix to the repository-defined identities.
3. Defer persistent recovery helper installation and Checkpoint 4B until the migrated deployment is locally validated, externally verified, reboot-verified, and accepted.

---

## 3. Sanitized Current-to-Target Mapping

| Component | Current Live Identity | Authoritative Repository Target Identity | Planned Transition Role |
| :--- | :--- | :--- | :--- |
| Compose project | `old project` | `autonomous-agent-lab` | Migrate to target project |
| Docker bridge network | `old network` | `autonomous-agent-lab_agent_net` | Create isolated target network |
| Redis persistent volume | `old Redis volume` | `autonomous-agent-lab_redis_data` | Create target volume, transfer state, retain old volume stopped |
| Redis container | `old Redis container` | `autonomous-agent-lab-redis-1` | Replace under target project; prevent old restart |
| Application containers (5) | `old project` service containers (`orchestrator`, `worker`, `research-agent`, `research-agent-2`, `analysis-agent`) | `autonomous-agent-lab` service containers for the same five service roles | Replace under target project; prevent old restart |
| Candidate Bundle & release Compose | Active deployed bundle (`20261209-3e916a199306-r48243252383`) | Identical byte-for-byte bundle | Preserve unchanged |
| Protected `.env` and secret root | Host-owned `.env` and `current/generation.json` plus six leaves | Same protected host paths and generation | Preserve unchanged (subject to M0-C precedence proof) |
| Host ingress tunnel | Host infrastructure outside release Compose | Unchanged (remains outside release Compose) | Verify routing and maintenance isolation in M0-I |

---

## 4. Candidate Bundle Immutability

- **Candidate Bundle** means the byte-identical bundle (`compose.release.yaml`, `candidate-manifest.json`, `SHA256SUMS`, `runtime-support/*`) and canonical manifest identity (`candidate_id`: `20261209-3e916a199306-r48243252383`, canonical `manifest_sha256`: `6d0ae1be6166f8f690390b7b9ae4df712aa7cb774d456bda57530caf277ee66b`).
- No Candidate Bundle file may be edited to accommodate the old naming prefix or to declare an external historical volume.
- All replacement containers must bind to the exact accepted Linux ARM64 OCI digests recorded in that Candidate Bundle.

---

## 5. Architecture Envelope

1. **Preservation of repository constants**: Increment 4 guards (`scripts/candidate_production_guards.py`), release contracts (`scripts/candidate_release.py`), recovery controller (`scripts/candidate_preprod_recovery.py`), and persistent helper (`scripts/tiny_agent_lab_preprod_recovery_helper.py`) retain their exact single-topology constants.
2. **No helper reuse or allowlist expansion**: The persistent recovery helper refuses the old topology by design and must not be expanded with volume-copy, cross-project stop, or migration operations, nor invoked before topology convergence.
3. **Separate migration authority**: Migration requires separate, temporary/bounded tooling governed outside the recovery helper's closed operation set.
4. **Maintenance before mutation**: Application or Redis mutation is blocked until a real maintenance mechanism is identified, independently verified, and proven to deny public task submission.
5. **Strict old/target mutual exclusion**: `old project` and `autonomous-agent-lab` must never run concurrently, bind loopback port `8080` concurrently, or run dual Redis instances concurrently. Dual Redis writers are a hard blocker.
6. **H2 helper sequencing**: Topology migration and reboot-verified acceptance complete first; helper installation, `sudo-rs` rule activation, privilege hardening, and Checkpoint 4B occur afterward against the converged target topology.
7. **Test and evidence limits**: No repository test currently validates cross-volume migration, and retained old containers/volumes serve only as evidence and rollback material—not proof of recoverability.

---

## 6. Transfer-Strategy Status (No Winner Selected)

No Redis state-transfer strategy is selected prior to M0 evidence and M1 review. Direct host mountpoint copying (`Strategy C`) is **not** approved merely because the volume driver is `local`.

| Strategy | Status | Summary and Constraints | M0 Evidence Required to Promote or Reject |
| :--- | :--- | :--- | :--- |
| **A. Docker-managed volume-to-volume copy** | **Conditionally viable** | Transfers persistence files between `old Redis volume` and target volume via an isolated, digest-pinned container while both application stacks are stopped. Requires strict image pinning, UID/GID fidelity, and clean removal of the temporary copy container. | `M0-D` (driver/options), `M0-E` (ACL/xattr/sparse layout), `M0-G` (capacity), `M0-H` (volume adoption & available digest-pinned image tools). |
| **B. Redis-native snapshot / AOF export and restore** | **Conditionally viable** | Exports consistent Redis persistence state via Redis-native checkpoint/export and restores into the target volume. Must preserve AOF tail consistency, generation-bound ACL startup invariants, and secret non-disclosure. | `M0-E` (AOF/RDB layout), `M0-F` (Redis version, persistence mode, clean-stop checkpoint markers), `M0-G` (capacity). |
| **C. Host filesystem-level copy** | **Conditionally viable** | Copies persistence data at the host filesystem level while Redis is stopped, without temporary containers. Cannot be promoted solely on `Driver == local`; requires explicit proof of driver behavior, mount options, ownership/ACLs/xattrs/sparse semantics, and Compose volume adoption. | `M0-D` (driver, options, scope), `M0-E` (exact file types, `uid`/`gid`, modes, ACLs, xattrs, sparse blocks), `M0-G` (disk/inode reserve), `M0-H` (Compose volume adoption). |
| **D. Reuse `old Redis volume` via fixed/external declaration** | **Rejected** | Violates formal Option 1 topology decision, mutates release Compose semantics, conflicts with `autonomous-agent-lab_redis_data` guards, and couples target writes to the rollback volume. | Excluded by governance decision and repository contract. |
| **E. Empty new volume + application replay/reseed** | **Rejected** | Destroys authoritative persisted Redis state and lacks repository replay/reseed support. | Excluded as state-destructive. |

---

## 7. Target-Volume Adoption Proof Requirement

1. **No manual-label assumption**: Creating `autonomous-agent-lab_redis_data` manually with guessed Compose labels is **not** assumed to work cleanly with the installed Docker Engine and Compose v2 (`5.8.1`).
2. **Required behavioral proof**: M1 must prove exact Compose `5.8.1` behavior for target-volume creation, required labels, driver and driver options, safe adoption by the exact `compose.release.yaml` declaration, and whether Compose can create `autonomous-agent-lab_redis_data` without starting any service.
3. **Empty-volume startup prevention**: Tooling must enforce fail-closed verification that `autonomous-agent-lab-redis-1` can never start against an empty or unverified volume.
4. **Throwaway proof**: If static contract analysis cannot conclusively establish Compose `5.8.1` volume-adoption behavior, a reviewed non-preproduction throwaway test outside protected pre-production paths is required in M1 before M2A.
5. **M0 prohibition**: M0 is strictly read-only and must never create `autonomous-agent-lab_redis_data`.

---

## 8. Separate Migration-Tooling Authority

Any future migration tooling designed in M1 must be separate, closed, reviewed, temporary/bounded, and inapplicable to production:

- **Single bound migration**: Strictly bound to one immutable `migration_id`, the exact accepted `candidate_id` and canonical `manifest_sha256`, exact `old project` topology, exact `autonomous-agent-lab` target topology, and the single M1-selected transfer strategy.
- **Closed interface**: No generic shell execution, no arbitrary filesystem paths, no arbitrary Docker/Compose subcommands, and no expansion of the Increment 5 persistent recovery helper.
- **Failure posture**: Zero automatic retry after `MUTATION_STARTED`; any failure or ambiguous transport outcome transitions conservatively to human review.
- **Scope isolation**: Explicitly refuses production lock paths and production host identities.

---

## 9. Migration-Lock Contract

Later reviewed M1 tooling must implement a dedicated pre-production migration lock rather than an ad hoc JSON file:

- **Dedicated path and exclusion**: Uses a separate pre-production operations lock path, never `/opt/tiny-agent-lab/operations/production-lock.json` and never `/var/lib/tiny-agent-lab-preprod-recovery/state/helper.lock`.
- **Ownership and creation**: Root-owned (`root:root`), mode `0o600`, created atomically with `O_CREAT | O_EXCL | O_NOFOLLOW` inside a verified non-symlink parent chain.
- **Single-updater durability**: Single updater per lock; atomic replacement via same-directory `O_EXCL` temporary file, file `fsync`, `os.replace`, parent-directory `fsync`, and monotonic revision checks.
- **Immutable bindings and posture**: Binds immutable `migration_id`, `candidate_id`, `manifest_sha256`, old/target topology identifiers, non-secret operator-readable posture, conservative ambiguous-outcome handling, and zero automatic deletion or retry after mutation.
- **Provisional timing policy**: Heartbeat and staleness thresholds (if used) remain provisional and are **not** accepted constants until proven in M1.
- **Proposed state model** *(subject to M1 proof; target creation, copy start/completion, and target Redis startup must remain distinct)*:
  1. `PRE_MUTATION`
  2. `MUTATION_STARTED`
  3. `TARGET_VOLUME_CREATED`
  4. `REDIS_COPY_STARTED`
  5. `REDIS_COPY_COMPLETE`
  6. `TARGET_REDIS_WRITE_ASSUMED`
  7. `TARGET_APPLICATION_WRITE_ASSUMED`
  8. `EXTERNAL_RESTORATION_VERIFIED`
  9. `REBOOT_VERIFIED`
  10. `COMPLETED`
  11. `INTERRUPTED_HUMAN_REVIEW_REQUIRED`
- **Implemented states**: `REBOOT_VERIFIED` and `COMPLETED` were proposed here and not implemented. The last successful lock state is `EXTERNAL_RESTORATION_VERIFIED`; M3 closure is recorded outside the lock (section 17).

---

## 10. Maintenance and Ingress Prerequisites

- **Mutation blocked until verified**: Cutover mutation is **blocked** until M0-I identifies a real maintenance-page or ingress-isolation mechanism and M1 establishes external verification.
- **Independent lifecycle**: Maintenance activation and restoration must remain independent of application `compose.release.yaml` bytes and must not depend on an application container remaining healthy during cutover.
- **External denial proof**: Following Increment 4's maintenance-mode contract (`normal -> maintenance-requested -> maintenance-active-verified -> mutation-permitted`), external verification from outside the host must prove public task submission (`POST /api/tasks`) is unavailable before stopping old writers.
- **Stale routing, caching, and partial failure**: M1 must account for DNS/edge/tunnel cache lag and ensure any failed verification or partial transition leaves external ingress safely in maintenance rather than serving inconsistent old/new responses.
- **Public privacy**: Private tunnel IDs, tokens, origin addresses, and internal ingress routing details must never appear in public repository artifacts.
- **Operator CLI maintenance gate protocol (`candidate_preprod_migration_cli.py migrate`)**:
  - JSON objects on `stderr` containing `"awaiting"` indicate a maintenance evidence request (including `"not_before"` when the lock exists).
  - JSON objects on `stderr` containing `"error"` indicate terminal failure.
  - Maintenance evidence names must be supplied through `stdin` (one name per line).
  - Each maintenance observation must be freshly recorded via `record-maintenance` **after** the corresponding prompt so `observed_at` is at or after `"not_before"` (`lock["updated_at"]`).
- **Operator CLI M2C ingress restoration protocol (`record-external-restoration` and `restore-ingress`)**:
  - The CLI does **not** independently probe Cloudflare or the public application.
  - `record-external-restoration` records a human-accepted observation claim: the operator must first perform and review the required Mac-side external checks (maintenance disabled, external `/health`, public task submission, and origin routing) and record `true` boolean flags only after those checks pass.
  - `restore-ingress` validates the `INGRESS_RESTORATION` authorization, evidence integrity, freshness, and lock state (`TARGET_APPLICATION_WRITE_ASSUMED -> EXTERNAL_RESTORATION_VERIFIED`); it does **not** itself disable Cloudflare maintenance rules or prove that the external probes actually occurred (preserving the separation between external observation, human acceptance, evidence recording, and authoritative state advancement).
  - **Collector SHA pinning**: `external-restoration` collector identity is pinned to the SHA-256 of `scripts/candidate_preprod_migration_cli.py`; changing the CLI source changes its collector SHA binding and may require policy reissue (never silently reuse an incompatible collector policy).
- **M2C-A external-restoration operator truth (accepted)**:
  - The CLI does not independently probe Cloudflare or the public application. `record-external-restoration` records a human-accepted observation claim, not an independently verified probe result.
  - The operator must first perform and review the required Mac-side external checks (public health, task submission, routing) and record boolean success values only after those checks pass.
  - `restore-ingress` validates authorization binding, evidence integrity, freshness, single use, and lock state. It does not itself disable Cloudflare maintenance rules, and its success does not establish that the external probes actually occurred — that assurance comes only from the operator having performed them.
  - Four distinct phases, each with its own responsible party: external observation (Mac-side checks) -> human acceptance (operator judgment) -> evidence recording (`record-external-restoration`, no lock mutation) -> authoritative state advancement (`restore-ingress`, revision-bound `INGRESS_RESTORATION` authorization plus pinned-collector evidence).
  - Collector SHA pinning: `evidence.collectors["external-restoration"]` pins the SHA-256 of the CLI source file that recorded the evidence. Changing the CLI source changes its collector digest, so an edited CLI will not match a previously issued policy — reissue the policy rather than silently reusing an incompatible collector binding.
- **M2C-A Option A collector-binding amendment (`bind-ingress-collector`, accepted)**:
  - **Human authorization**: When an accepted M2B lock at `TARGET_APPLICATION_WRITE_ASSUMED` (`interrupted_from is None`) omits `evidence.collectors["external-restoration"]`, a separate revision-bound, single-use `bind-external-restoration-collector` authorization (explicitly carrying `collector_sha256`) is required before `bind-ingress-collector` can amend the lock.
  - **Policy transition**: The amendment permits **only** adding `evidence.collectors["external-restoration"] = external_restoration_collector_sha256()` and advancing `revision` (`r -> r + 1`) and `policy_sha256`. All historical M2B evidence and `consumed/` authorizations remain untouched; downstream `ingress-restoration` authorizations must bind to the amended `policy_sha256` and new `lock_revision`.
  - **Durable audit & crash semantics**: Under the exclusive updater lock, prerequisites are validated, the authorization is consumed durably (`_consume`), an immutable `policy-amendment-rev<N>-<auth_sha256[:16]>.json` audit record is written (`O_EXCL`, `0600`, not modeled as policy-pinned evidence), and `migration-lock.json` is atomically replaced (the commit point). A crash before consume leaves no mutation; after consume leaves old lock with authorization burned; after audit write leaves old lock with a preserved orphan audit. Orphan audits are never deleted or overwritten; any uncommitted retry requires a fresh human authorization, which writes a distinct digest-bound audit record while `read_migration_lock()` verifies the exact committed audit referenced by `policy_amendment`.
  - **Security & Cloudflare boundaries**: Assumes the trusted-UID operator boundary (`admin.issue_authorization` / CLI); `bind-ingress-collector` does not authorize or perform Cloudflare maintenance changes, which remain a separate human-governed step.

---

## 11. Cutover Invariants

1. **Project-name precedence**: M0-C must determine whether target `.env` or environment variables define `COMPOSE_PROJECT_NAME`, and M1 tooling must enforce explicit precedence (`--project-name autonomous-agent-lab` paired with top-level `name: autonomous-agent-lab`) to prevent wrong-project startup.
2. **Maintenance first**: External maintenance verification (`mutation-permitted`) precedes the first service stop (`MUTATION_STARTED`).
3. **Writer shutdown before Redis**: All five old application writers (`orchestrator`, `worker`, `research-agent`, `research-agent-2`, `analysis-agent`) stop before `old Redis container`; zero running old writers must be proven prior to stopping Redis.
4. **Clean Redis shutdown**: `old Redis container` receives a clean shutdown with verifiable post-stop persistence evidence; zero running Redis containers and zero active volume attachers must be proven before transfer.
5. **Stopped transfer window**: State transfer and deterministic verification occur while **both** old and target application stacks are stopped.
6. **Target Redis alone first**: `autonomous-agent-lab-redis-1` starts alone against the verified `autonomous-agent-lab_redis_data` volume, passes generation-bound sealed startup-window health verification (`redis-healthcheck.sh`), and passes persisted-state continuity checks before any target application service starts.
7. **Ordered application startup**: Target `orchestrator` starts and reaches healthy readiness before `worker`, `research-agent`, `research-agent-2`, and `analysis-agent` start (matching repository `depends_on` / `ORCHESTRATOR_BASE_URL` and Increment 5 recovery sequencing).
8. **Target health proof**: Acceptance requires accepted ARM64 image identities, exact `autonomous-agent-lab_redis_data` mount, exact `autonomous-agent-lab_agent_net` attachment, exact `generation.json` secret mounts, sealed Redis startup evidence, authenticated health, persistence continuity, and single-writer verification—not HTTP reachability alone.
9. **Old-topology suppression**: Explicit M1 controls informed by M0-K must prevent `old project` containers from restarting during cutover, daemon restart, reboot, interruption, or rollback.
10. **Smoke task treated as mutation**: Creating a functional smoke task mutates Redis/application state. Smoke-task execution must either be deferred until target state is accepted as authoritative or explicitly transition the lock to `TARGET_APPLICATION_WRITE_ASSUMED` beforehand, recording only non-secret task metadata (never sensitive prompt text).
11. **Secret reuse under mutual exclusion**: Reusing the immutable `.env` and `current/generation.json` secret tree is valid only while strictly one topology runs; zero secret rotation occurs as part of topology migration unless separately authorized.

---

## 12. Rollback Truth (Classes A through G)

Retained old containers, networks, and volumes are **evidence and rollback material only**, never proof of recoverability. Rollback is strictly human-authorized and never automatic after ambiguity.

| Class | Lifecycle Boundary | Authoritative Volume & Topology | Rollback Truth |
| :--- | :--- | :--- | :--- |
| **A** | Before `MUTATION_STARTED` | `old project` / `old Redis volume` | No host state changed; normal retry may be authorized after human review. |
| **B** | After old writers stop, before target volume mutation | `old project` / `old Redis volume` | `old project` and `old Redis volume` remain authoritative; restarting requires explicit evidence of zero target resources/writes and human review/authorization. Any retry is strictly limited to a bounded human-authorized re-attempt of the stopped-writer phase and never means automatic continuation, automatic migration resumption, target-volume creation, Redis transfer, target Redis start, or progression to another stage; migration remains stopped until a separate human decision authorizes the next exact action. |
| **C** | After `TARGET_VOLUME_CREATED` or incomplete copy (`REDIS_COPY_STARTED`) | `old Redis volume` (if proven untouched) | Target volume is non-authoritative; source remains authoritative only if proven untouched; target cleanup is separately gated. |
| **D** | After `REDIS_COPY_COMPLETE`, before target Redis starts | `old Redis volume` | Target is a verified copy that never started or accepted writes; rollback may remain lossless if source stayed untouched. |
| **E** | After `TARGET_REDIS_WRITE_ASSUMED` | Target topology (`old Redis volume` presumed stale) | **Lossless rollback is NOT presumed.** Old volume is stale unless proven otherwise; reverting may discard target-era state; human review is mandatory. |
| **F** | After `TARGET_APPLICATION_WRITE_ASSUMED` or ingress restoration | Target topology | **State-divergence decision.** No automatic rollback; requires explicit data-loss assessment and complete target shutdown before any old restart. |
| **G** | After host reboot | Must be re-established from live evidence | Retention alone does not establish lossless recovery; authoritative volume and running topology must be proven from host evidence before action. |

---

## 13. Deterministic Verification Categories

M0 evidence (`M0-D`, `M0-E`, `M0-F`, `M0-G`) determines which of the following categories apply and how M1 enforces them:

- Source and target Docker volume identities (`Name`, `Driver`, `Options`, `Labels`, `Mountpoint`);
- Proof source volume remained untouched across transfer (zero attachers; pre/post metadata and digest parity);
- Closed persistence-file inventory (no unexpected or untracked artifacts);
- File types (regular files and directories only), byte sizes, `uid`, `gid`, octal mode, and `st_nlink`;
- POSIX ACLs, extended attributes (`xattrs`), sparse-block allocation, and timestamps where semantically relevant;
- Non-secret byte-content hashes (SHA-256) of persistence files inside the data volume—if selected and proven safe, byte-content hashing belongs strictly to M1 migration-tooling design or M2 transfer verification after separate human authorization, must be produced only by reviewed tooling without exposing Redis keys, values, secrets, or file content, and is not authorized by this document or by M0 acceptance;
- Redis `7.4.12` persistence-format compatibility;
- Post-start sealed replay-integrity startup marker and authenticated health evidence (`redis-healthcheck.sh`);
- Persisted application-state continuity observed via target `orchestrator` APIs.

---

## 14. Complete M0 Evidence Contract (`M0-A` through `M0-L`)

M0 is strictly **read-only evidence collection** with zero commands generated here and zero mutation capability.

### M0-A — Repository and Candidate
- **Evidence required**: Exact `main` commit (`ae1926e50feffcc7fb8955eef0cddaf5b330593a`), clean worktree, byte-identical Candidate Bundle (`20261209-3e916a199306-r48243252383`, canonical `manifest_sha256` `6d0ae1be...`), expected target constants, 5 OCI image digests, zero local divergence.
- **Why required**: Establishes the immutable repository and candidate anchor before inspecting host state.
- **Sensitive information**: None (public repository metadata).
- **Permitted summarized output**: Commit SHAs, candidate ID, canonical manifest digest, clean-worktree status.
- **Stop conditions**: Non-clean worktree, unexpected `HEAD`/`origin/main`, or manifest digest mismatch.
- **Future decision supported**: Baseline authority for M1 tooling and M2A preflight.
- **Explicit read-only guarantee**: Local Git and repository read checks only; no branch or file changes.

### M0-B — Old Live Topology
- **Evidence required**: Exact `old project` classification, six service roles, container runtime states, restart policies, port bindings, image identities, network, Redis volume attachment, and candidate identity.
- **Why required**: Confirms live deployment state has not drifted since Gate B3/B4 before planning M1 tooling.
- **Sensitive information**: Container names, internal network/volume names, private paths.
- **Permitted summarized output**: Redacted per-service status table (`old project`, running count, restart policy, loopback `:8080` binding, candidate match yes/no).
- **Stop conditions**: Any stopped/unhealthy service, image drift, dual projects running, or unexpected port exposure.
- **Future decision supported**: M1 stop-order design and M2A baseline verification.
- **Explicit read-only guarantee**: Narrowly projected Docker read queries only; zero container or daemon mutation.

### M0-C — Project-Name Sources
- **Evidence required**: Release Compose top-level `name`, whether target `.env` defines `COMPOSE_PROJECT_NAME` (key presence only), whether service/shell environment defines `COMPOSE_PROJECT_NAME` (key presence only), and exact Compose `5.8.1` precedence behavior.
- **Why required**: Prevents accidental selection of `old project` during migration or subsequent helper operations.
- **Sensitive information**: Target `.env` contents and environment variable values.
- **Permitted summarized output**: Key presence yes/no (zero `.env` values or unrelated key names), Compose top-level `name`, precedence rule.
- **Stop conditions**: Unsafe `.env` permissions, `.env` parse failure, or risk of printing `.env` values.
- **Future decision supported**: Whether `.env` needs a separate human-authorized adjustment or can be reused with explicit `--project-name`.
- **Explicit read-only guarantee**: Bounded non-secret key-presence check only; no `.env` values output or modified.

### M0-D — Source Redis Volume
- **Evidence required**: Docker volume `Driver`, `Options`, `Labels`, `Scope`, mountpoint category (without public path disclosure), all attached containers, running attachers, and source volume read/write role.
- **Why required**: Determines feasibility of Strategy C vs A/B and proves exact source-volume baseline.
- **Sensitive information**: Host volume mountpoint path, exact volume/container names.
- **Permitted summarized output**: Driver, scope, option presence, label keys/roles, attacher count, read/write posture (no mountpoint paths or DB contents).
- **Stop conditions**: Missing source volume, multiple Redis attachers, or unexpected driver constraints.
- **Future decision supported**: Transfer strategy selection (`A`, `B`, or `C`) in M1.
- **Explicit read-only guarantee**: Metadata-only volume/attachment inspection; zero volume creation, copy, or removal.

### M0-E — Persistence Layout
- **Evidence required**: Bounded metadata-only inventory of persistence artifacts inside `old Redis volume` (file types, relative role classification such as AOF base/incr/manifest vs RDB, byte sizes, owner/group, mode, `st_nlink`, directory structure, AOF multipart layout, RDB presence, ACL/xattr presence, sparse-file relevance).
- **Why required**: Establishes deterministic M1 transfer verification categories and surfaces any ACL/xattr/sparse/ownership constraints.
- **Sensitive information**: Redis keys/values (never read), internal volume path.
- **Permitted summarized output**: File-role counts, AOF/RDB structure summary, owner/group/mode classifications, ACL/xattr/sparse presence yes/no (zero Redis data or key names).
- **Stop conditions**: Unreadable volume metadata, unexpected file types (symlinks/FIFOs/sockets), or any read of database content.
- **Future decision supported**: Strategy A vs B vs C selection and M1 verifier specification.
- **Explicit read-only guarantee**: Collects persistence artifact roles and `stat` / directory-structure metadata only; does **not** read or hash Redis persistence-file content and executes zero DB queries. Any future byte-content hashing, if selected and proven safe, belongs solely to M1 tooling design or M2 transfer verification under separate human authorization, must be produced only by reviewed tooling without exposing Redis keys, values, secrets, or file content, and is not authorized by this document or by M0 acceptance.

### M0-F — Clean-Stop Capability
- **Evidence required**: Running Redis version, configured persistence flags (`--appendonly`, save/RDB behavior), supported graceful `SIGTERM` shutdown behavior, and verifiable post-shutdown markers (without executing shutdown in M0).
- **Why required**: Ensures Stage 2 can stop `old Redis container` cleanly and verify flush completion before transfer.
- **Sensitive information**: None (runtime configuration flags and version metadata only; no secrets or DB values).
- **Permitted summarized output**: Redis version, AOF/RDB configuration summary, expected graceful shutdown behavior.
- **Stop conditions**: AOF unexpectedly disabled or incompatible persistence configuration.
- **Future decision supported**: Strategy B vs C vs A feasibility and Stage 2 clean-stop verification gate.
- **Explicit read-only guarantee**: Inspects configuration metadata only; executes no `stop`, `kill`, `BGSAVE`, or Redis write.

### M0-G — Capacity
- **Evidence required**: Source volume logical usage (bytes), allocated disk blocks, filesystem free space on volume storage filesystem, Docker root storage free space, inode headroom, and a derived reserve formula (`source_allocated + rewrite_and_safety_margin`, replacing any fixed `2.5x` heuristic).
- **Why required**: Prevents disk or inode exhaustion during duplicate-volume transfer or subsequent AOF rewrites.
- **Sensitive information**: Internal filesystem paths and device identifiers.
- **Permitted summarized output**: Source usage bytes/blocks, free bytes and inodes, derived reserve requirement and pass/fail headroom (paths redacted).
- **Stop conditions**: Insufficient free bytes or inodes under the derived reserve formula.
- **Future decision supported**: Transfer feasibility and M2A capacity go/no-go gate.
- **Explicit read-only guarantee**: `df` / metadata size queries only; zero writes or allocations.

### M0-H — Compose Volume Adoption
- **Evidence required**: Installed Docker and Compose versions, repository `compose.release.yaml` volume declaration, exact adoption unknowns requiring proof (no-start creation, label matching, empty-volume prevention), and availability of a safe non-preproduction throwaway workspace.
- **Why required**: Prevents Compose from rejecting a pre-populated volume or silently creating an empty/duplicate volume.
- **Sensitive information**: None.
- **Permitted summarized output**: Docker/Compose versions, list of unknowns, throwaway test feasibility yes/no.
- **Stop conditions**: Version mismatch or inability to verify Compose adoption safely outside pre-production in M1.
- **Future decision supported**: M1 throwaway proof design and target-volume creation contract.
- **Explicit read-only guarantee**: Version and local workspace checks only; creates **no** pre-production target volume.

### M0-I — Ingress and Maintenance
- **Evidence required**: Ingress origin category (`cloudflared` packaging/service), whether ingress targets loopback (`127.0.0.1:8080`) or a Docker network identity, existing maintenance capability, independent activation and restoration control category, external `POST /api/tasks` denial evidence method, stale-route/cache risk, and partial-failure behavior.
- **Why required**: Cutover mutation is blocked until a real maintenance path and origin routing behavior are established.
- **Sensitive information**: Tunnel IDs, tunnel tokens, Cloudflare credentials, internal addresses/hostnames, raw tunnel config.
- **Permitted summarized output**: Origin category (`loopback` vs `docker-network`), maintenance capability `present/absent`, control category, cache risk, external verification plan (zero tokens, IDs, or private configs).
- **Stop conditions**: Tunnel config inaccessible, origin coupled strictly to `old network` without a safe transition, or absent maintenance path with no approved alternative.
- **Future decision supported**: Human decision on maintenance mechanism and M1 ingress/maintenance integration.
- **Explicit read-only guarantee**: Read-only service/config classification only; zero tunnel restart, token access, or maintenance activation.

### M0-J — Existing Locks and Helper State
- **Evidence required**: Confirmation that no migration lock exists, canonical production lock remains absent/unrelated, helper binaries/identity/state/authorizations remain absent, and Checkpoint 4B remains unauthorized.
- **Why required**: Verifies clean pre-migration baseline and confirms H2 helper sequencing remains intact.
- **Sensitive information**: Private paths if any unexpected lock existed.
- **Permitted summarized output**: `ABSENT` classifications per role.
- **Stop conditions**: Unexpected existing migration lock, production lock conflict, helper installation, or authorization.
- **Future decision supported**: M1 lock path readiness and H2 preservation.
- **Explicit read-only guarantee**: Metadata existence checks only; creates or acquires zero locks or authorizations.

### M0-K — Old-Topology Reboot Hazard
- **Evidence required**: Exact container restart policies, Docker daemon explicit-stop persistence across daemon restart and host reboot, presence/absence of host `systemd` units, timers, cron jobs, or watchdogs that could restart containers, Docker daemon startup configuration, and evidence required to keep `old project` stopped across all failure/reboot modes.
- **Why required**: Retaining `unless-stopped` containers alone does not guarantee they remain stopped across every reboot, daemon restart, or interruption path.
- **Sensitive information**: Custom service-unit names/paths if present.
- **Permitted summarized output**: Restart policies, external auto-starter presence yes/no, daemon startup behavior summary, required suppression invariants.
- **Stop conditions**: Undocumented external auto-restarter or policy conflict that would revive `old project`.
- **Future decision supported**: M1 old-topology restart suppression design.
- **Explicit read-only guarantee**: Inspects unit/config metadata only; stops, edits, or reboots nothing.

### M0-L — Security and Authority
- **Evidence required**: Confirmation of administrative read/execution path, `transport identity` isolation (non-`docker`, denied deployment tree), private sudoers posture summary, and least-privilege migration-tool authority requirements (zero policy mutation).
- **Why required**: Ensures M1 migration tooling operates cleanly under bounded administrative authority without weakening `transport identity` isolation or prematurely altering sudoers.
- **Sensitive information**: Usernames, raw sudoers policy lines.
- **Permitted summarized output**: Role-based posture (`administrative identity` ready, `transport identity` isolated), zero raw policy text.
- **Stop conditions**: Loss of non-interactive admin path or unexpected `transport identity` Docker/deployment access.
- **Future decision supported**: M1 tooling execution boundary and H2 timing.
- **Explicit read-only guarantee**: Non-mutating posture verification only; makes zero sudoers, user, or group changes.

---

## 15. M0 Privacy and Output Boundaries

- **Excluded from M0 outputs and public artifacts**: Real old topology names, hostnames, IP addresses, SSH aliases, usernames, tunnel IDs or tokens, raw sudoers policy, exact private filesystem paths (beyond stable public repository contract paths), `.env` values, secret values or hashes, Redis keys or values, and private network configuration.
- **Private session retention only**: Narrowly bounded non-secret metadata (e.g., volume driver, logical/allocated byte counts, persistence file-role inventory, ingress origin category, `COMPOSE_PROJECT_NAME` key presence) may be retained privately to design M1.

---

## 16. Mandatory M0 Command-Review Gate

No M0 execution is authorized until every step below occurs in order:

1. Human acceptance of this M0 evidence contract (`M0-A` through `M0-L`).
2. Separate preparation of exact read-only M0 inspection command definitions.
3. Independent review of those exact M0 command definitions.
4. Per-group human operator approval prior to each command group.
5. Sequential execution of approved groups, one at a time.
6. Stop and report complete redacted M0 evidence upon completion or on any stop condition.
7. Zero automatic transition to M1 tooling implementation or M2 migration execution.

### M0 Readiness Rule
M0 is ready for command-design review only when all twelve evidence groups (`M0-A`..`M0-L`) are complete, all public/private boundaries are defined, no group requires mutation, uncertain reads fail closed, repository and host scopes stay separated, and M0 cannot create a target volume, lock, maintenance state, or migration artifact.

---

## 17. Bounded Checkpoint Structure (No Increment 6)

- **M0**: Read-only evidence collection (`M0-A` through `M0-L`) only; stop and report.
- **M1**: Select transfer strategy (`A`, `B`, or `C`); design and implement separately reviewed bounded migration tooling, lock, old-topology restart suppression, and maintenance integration; perform any required non-preproduction throwaway Compose `5.8.1` volume-adoption proof; zero live pre-production mutation.
- **M2A**: Final read-only preflight on the pre-production host and explicit human go/no-go gate.
- **M2B**: Maintenance activation and external denial verification -> stop old writers -> clean stop old Redis -> target volume creation and verified state transfer -> start target stack in order -> local validation; **stop before restoring ingress**.
- **M2C**: Ingress restoration and Mac-side external verification; **stop before reboot**.
- **M3**: Separately authorized host reboot verification (`old project` remains stopped, `autonomous-agent-lab` healthy, Redis state continuous, external ingress healthy) -> record the reboot evidence and closure outside the migration lock, which remains `EXTERNAL_RESTORATION_VERIFIED` -> human acceptance of migrated topology with old resources retained stopped; **stop before helper installation**.
- **M3 disposition**: M2D, the operational reboot-survival and historical-retirement checkpoint, was not originally defined as M3. Its accepted evidence supports the applicable M3 closure requirements; [the closure record](review/adr-0016-m3-closure-record.md) states which requirements it covers and which it does not. No `COMPLETED` state is required, and the lock remains `EXTERNAL_RESTORATION_VERIFIED`, revision `17`.
- **Deferred, not performed at Increment 5 closure**: Helper installation and `sudo-rs` rule/privilege-hardening migration (**H2**), followed by separate **Checkpoint 4B** reconsideration. These were originally planned as an Increment 5 continuation. Increment 5 has since been closed without them; they are not cancelled, no further disposition is recorded, and each still requires separate human authorization.
- **Later H2 status (2026-12-19)**: administrative hardening was accepted after the closure above; helper installation remains deferred and Checkpoint 4B is not performed. The historical `old project` resources are reported retired. See the [H2 hardening record](review/h2-security-hardening-record.md).
- **No Increment 6** is created.

---

## 18. Decisions Remaining After M0

1. **Redis transfer strategy (`A` vs `B` vs `C`)** informed by `M0-D`, `M0-E`, `M0-F`, `M0-G`, and `M0-H`.
2. **Target-volume adoption proof** (`M0-H` throwaway proof design in M1).
3. **Maintenance-page and ingress transition mechanism** informed by `M0-I`.
4. **Old-topology restart suppression mechanism** informed by `M0-K`.
5. **`.env` `COMPOSE_PROJECT_NAME` handling** (if present in `M0-C`).
6. **Smoke-task cutover timing** (deferred past acceptance vs explicit `TARGET_APPLICATION_WRITE_ASSUMED`).
7. **Retention window and post-4B archive/cleanup gate** for retained stopped `old project` resources.

---

## 19. Explicit Non-Authorizations

This document does **not** authorize:

- M0 execution or operational command generation;
- SSH, host access, `sudo`, or Docker/Compose execution;
- migration-tool or lock implementation;
- target-volume creation, maintenance activation, container stop/start, or Redis transfer;
- helper installation, `sudo-rs` policy changes, authorization creation, or Checkpoint 4B;
- Increment 6 or any production promotion or production host activity.

Specifically, **M0 execution remains unauthorized**, **live topology migration remains unauthorized**, and **Checkpoint 4B remains unauthorized**.
