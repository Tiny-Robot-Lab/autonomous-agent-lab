# Pre-Production Same-Candidate Recovery Tooling (ADR-0016 Increment 5, Checkpoint 2 + Persistent Helper Amendment)

Operator-side recovery controller for the exact same-candidate
pre-production sequence. The public CLI exposes exactly three verbs:
`inspect`, `recover`, and `verify`. Production runners implement real,
bounded execution over `subprocess.Popen` (with incremental streaming byte
caps), hardened non-interactive OpenSSH transport invoking a fixed
persistent root-owned helper over `sudo -n --`, and operator-side HTTPS
`urllib` verification. All automated validation remains offline: tests
inject fakes or mock low-level process/network boundaries, and no live
SSH, Docker, HTTP, Cloudflare, or host mutation occurs in repository
validation.

> **Status note (2026-12-19):** the helper is **not installed**; its installation is deferred. Host
> hardening has since gone ahead without it: `ubuntu` has no `sudo` and no SSH key, and `tom` needs
> a password for `sudo`. The account and sudoers statements below record the Checkpoint 4A
> observation and the design, not the current host. The controller's SSH transport cannot be used
> in this state. See the [H2 hardening record](review/h2-security-hardening-record.md).

## Checkpoint 4A Basis for the Amendment

Checkpoint 4A verified on `home-core-dev` (`aarch64`) that the prior
unprivileged ephemeral-helper model failed safely before acquiring a lock
or mutating anything:

- `ubuntu` can run `python3`, and Docker CLI / Compose exist, but `ubuntu`
  cannot access `/var/run/docker.sock` or the protected deployment tree
  (`/opt/tiny-agent-lab-preprod`, owned `root:tiny-agent-lab` `0750`, with
  candidate `compose.release.yaml` `0640` and `.env` `0600` owned
  `tiny-agent-lab:tiny-agent-lab`).
- `sudo-rs 0.2.13-0ubuntu1.3` is installed; `ubuntu` and `tom` currently
  have broad cloud-init sudoers rules pending the privilege-hardening
  migration.

Tom approved amending Increment 5 (without creating a superseding ADR or
an Increment 6) to replace the unprivileged ephemeral helper with a
persistent root-owned policy-enforcement helper and closed authorization
model while preserving the 30-phase sequence, candidate/manifest
binding, mutation posture, and retained-lock semantics.

Note on live pre-production deployment identity and Pre-Checkpoint-4B
decision gate: Checkpoint 4A observed Redis volume
`tiny-agent-lab-preprod_redis_data` and secret root
`/opt/tiny-agent-lab-preprod/secrets/redis/current` under
`/opt/tiny-agent-lab-preprod`. The repository helper and controller
enforce a single governed repository project topology
(`autonomous-agent-lab`, `autonomous-agent-lab_redis_data`,
`autonomous-agent-lab-redis-1`, `autonomous-agent-lab_agent_net`) and do
not guess or accept dual unrelated project names simultaneously. Every
authorization record binds one exact project, Redis volume, Redis
container, network, compose file, and bundle root, and controller and
authorization topology must match fail-closed. Before any Checkpoint 4B
live recovery authorization, a separate read-only host inspection must
reconcile the accepted Candidate Bundle, release Compose, resolved
Compose topology, deployment directory, container names, network, and
volume, and Tom must explicitly approve the single finalized topology.

## Account and Trust Model

- `ubuntu`: SSH transport identity only. After migration: no general
  `sudo`, no `docker` group membership, no direct access to protected
  deployment files, `.env`, secrets, or helper state, and cannot create,
  edit, extend, renew, or revoke authorizations.
- `tom`: Human administrator and approval authority for helper bootstrap,
  installation/replacement, authorization creation, revocation, removal,
  and administrative recovery.
- `tiny-agent-lab`: Workload and protected-deployment file owner
  (distinct from inside-container `Config.User`). Not an interactive
  administrator.
- Root-owned recovery helper (`/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper`):
  Fixed reviewed standard-library-only policy-enforcement point. Accepts
  no CLI arguments, validates self-identity and filesystem trust before
  dispatch, verifies a root-owned time-bounded single-use-request-ID
  authorization session, constructs all Docker/Compose argv internally
  from validated identifiers and fixed constants, and writes root-owned
  audit records.

## Fixed Sudo Invocation and Hardened OpenSSH Transport

- Fixed remote command:
  `sudo -n -- /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper`
  with zero command-line arguments passed to the helper.
- Proposed inert `sudo-rs` (`0.2.13-0ubuntu1.3`) rule template
  ([sudoers-tiny-agent-lab-preprod-recovery.template](../infrastructure/recovery/sudoers-tiny-agent-lab-preprod-recovery.template)):
  `ubuntu ALL=(root:root) NOPASSWD: /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper ""`
  This template is never installed during repository tests and live
  compatibility is NOT claimed before target-host validation. Prior to
  activation, host validation on `home-core-dev` must verify:
  - `visudo -c -f` syntax acceptance under installed `sudo-rs 0.2.13-0ubuntu1.3`;
  - exact `""` no-argument matching;
  - exact `root:root` run-as specification;
  - `env_reset` and `secure_path` active;
  - no dangerous `env_keep` entries (`PATH`, `PYTHONPATH`, `PYTHONHOME`,
    `DOCKER_HOST`, `DOCKER_CONTEXT`, `DOCKER_CONFIG`, proxies, `HOME`);
  - no alternate or broader sudo entry matching `ubuntu` after migration.
- Helper isolated execution environment (even if host sudo defaults are
  weaker than expected): the fixed no-arg launcher at
  `/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper` resets
  environment inheritance and `os.execve`s `/usr/bin/python3 -I -E -s` on
  `/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py` with a
  fixed minimal constant environment (`PATH`, `LANG`, `LC_ALL`, `TZ`).
  Inside the helper, Docker and Compose execute solely via
  `/usr/bin/docker` (never via `PATH` lookup) with fixed minimal child
  environment plus only validated deployment runtime keys when creating
  or starting Compose services.
- Rejected at the controller/transport boundary: helper CLI arguments,
  `sudo sh`, `sudo python3`, `sudo docker`, `sudo env`, interpreter-prefixed
  helper execution, caller-supplied environment assignments, caller-supplied
  working directories, alternate helper paths, and shell redirection.
  `validate_remote_argv` accepts exclusively `FIXED_SUDO_HELPER_ARGV`;
  inert Docker/Compose translation uses separated
  `validate_compose_translation_argv` (never SSH-executable).
- Hardened OpenSSH options: `-o BatchMode=yes`,
  `-o StrictHostKeyChecking=yes`, `-o ClearAllForwardings=yes`,
  `-o ForwardAgent=no`, `-o ForwardX11=no`, `-o RequestTTY=no`,
  `-o ControlMaster=no`, `-o ControlPath=none`,
  `-o ServerAliveInterval=15`, `-o ServerAliveCountMax=3`, `-T`,
  `-F /dev/null`, and `-o IdentitiesOnly=yes` when an identity file is
  supplied.
- **N1 Clean stdout framing:** Non-interactive SSH output must contain only
  the bounded single-line helper JSON frame. Unexpected shell banners or
  `rc` startup text fail closed as transport contamination.
- **N3 Remote orphan processes:** SSH disconnect, timeout, or byte-cap
  abort may leave a remote Docker/Compose child running. Any transport
  ambiguity on mutation-capable operations remains conservatively
  classified as unknown outcome (`MUTATION_STARTED` /
  `REDIS_WRITE_ASSUMED`), interrupts the authorization and retained lock,
  and requires live human review before any later action (no automatic
  retry or rollback).

## Filesystem Trust and Helper Identity Contract

The helper uses component-by-component lexical validation paired with
`dir_fd` / `O_NOFOLLOW` / `fstat` / `st_nlink == 1` checks from `/`
downward (never relying on `realpath` followed by a later `open`).

- Launcher executable: `/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper`
  - regular file, `root:root`, mode `0755`, not a symlink,
    hard-link count `1`, root-owned ancestor chain with no group-writable
    (`0o020`) or world-writable (`0o002`) trusted ancestor.
  - verifies `/usr/bin/python3` (`root:root`, regular, non-writable) and
    `helper_source_path`, and `execve`s `/usr/bin/python3 -I -E -s`.
- Helper module: `/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py`
  - regular file, `root:root`, mode `0644`, not a symlink,
    hard-link count `1`, verified via `dir_fd` + `O_NOFOLLOW`.
- Helper identity record: `/etc/tiny-agent-lab-preprod-recovery/helper-identity.json`
  - parent directory `root:root`, mode `0700`, not a symlink;
  - identity file regular file, `root:root`, mode `0600`, not a symlink,
    hard-link count `1`.
  - binds `schema_version`, `protocol` (`adr0016-inc5-helper-v2`),
    `launcher_path`, `installed_launcher_sha256`,
    `reviewed_launcher_sha256`, `helper_source_path`,
    `installed_helper_sha256`, `reviewed_helper_sha256`,
    `source_commit`, `installation_generation`, `supported_operations`,
    `installed_at`, and `installed_by`.
- Persistent state root: `/var/lib/tiny-agent-lab-preprod-recovery`
  - namespaces: `authorizations`, `requests`, `audit`, `state`;
  - root and namespace directories `root:root`, mode `0700`, non-symlink;
  - `state/helper.lock` reopened without repairing permissions (`0o600`,
    `root:root`, regular, non-symlink, `nlink == 1` enforced fail-closed);
  - security-sensitive state files regular files, `root:root`, mode `0600`,
    non-symlink, hard-link count `1`;
  - `state/installation.json` binds `installation_generation`,
    `installed_helper_sha256`, `installed_launcher_sha256`, and `protocol`
    to detect generation or launcher drift.
- Deployment-tree trust model & residual pathname window:
  - Target `.env` is opened component-by-component via `dir_fd` + `O_NOFOLLOW`
    and read solely from the retained file descriptor (zero re-open).
    `secret_root` is validated component-by-component via `dir_fd` +
    `O_NOFOLLOW`. `bundle_root` and `compose_file` are opened via `dir_fd` +
    `O_NOFOLLOW` and verified immediately before and after Compose
    invocation using `(st_dev, st_ino)` identity snapshots.
  - Because `docker compose --project-directory <path> -f <file>` takes
    pathnames, a microscopic check-then-use pathname window remains after
    snapshot validation; however, every ancestor and target is owned by
    `root` or exact protected deployment owner (`tiny-agent-lab`) with no
    group/world write bits, so `ubuntu` cannot rename or substitute any
    component in that window (only `root` or the protected owner can).

The helper fails closed if its installed SHA-256 differs from the identity
record, if the identity record or `state/installation.json` is missing,
malformed, or inconsistent, if ownership/mode/hard-link count is wrong, if
any trusted component is a symlink, or if an ancestor is group/world-writable.
Self-hashing defends the reviewed operational boundary against non-root
alteration and accidental drift; it does not claim protection against root
compromise.

## Request, Authorization, Operation, Response, and Audit Contracts

- **Request channel:** Controller sends exactly one canonical UTF-8 JSON
  request (`<= 8192` bytes) followed by one `\n` over helper stdin.
  No trailing bytes/frames, no NUL bytes, no duplicate JSON keys, no
  unknown top-level or operand keys, strict types, and secrets forbidden.
  Top-level keys bind `schema_version`, `protocol`, `authorization_id`,
  `authorization_nonce`, `request_id`, `operation`, `candidate_id`,
  `manifest_sha256`, `helper_sha256`, `inner_timeout`, and closed
  `operands`. Request JSON never selects executables, shell/Python text,
  Docker/Compose argv, filesystem paths, environment mappings, or working
  directories; deployment paths live in the root-owned authorization record.
- **Authorization classes and conservative constants:**
  - `read_only_inspection` (`inspect`): allows only read-only inspection
    and `authorization-status` / `seal-authorization`.
    Constants: `DEFAULT_INSPECT_TTL_SECONDS = 900` (15m, max `900`),
    `INSPECT_MAX_REQUESTS = 8` (1 `probe-prerequisites` + bounded margin).
  - `same_candidate_recovery` (`recover`): allows the reviewed 30-phase
    operation set.
    Constants: `DEFAULT_RECOVER_TTL_SECONDS = 3600` (60m, matching
    `LOCK_STALE_AFTER_SECONDS`), `RECOVER_MAX_REQUESTS = 280` (26 fixed
    calls across phases 5-26 + up to `4 * 60 = 240` max bounded poll calls
    + 14 headroom).
  - `post_recovery_verification` (`verify`): allows read-only inspection,
    `redis-healthcheck`, `local-http-get`, `authorization-status`, and
    `seal-authorization` (refuses all service/container mutations and
    `local-http-post`).
    Constants: `DEFAULT_VERIFY_TTL_SECONDS = 1800` (30m, max `1800`),
    `VERIFY_MAX_REQUESTS = 24` (9 verification calls + bounded margin).
  `ubuntu` and request JSON cannot choose or extend TTL or request limits.
- **Authorization invariants & nonce delivery:**
  - Controller CLI accepts ONLY `--authorization-nonce-file` (inline
    `--authorization-nonce` is removed and rejected); private file checks
    (`regular`, `no symlink`, `nlink == 1`, `0600`/`0400`, bounded, valid
    UTF-8, single valid nonce) run only when production runners are built,
    and the nonce is never copied into `spec`, artifacts, logs, argv, or env.
  - `created_by` in the authorization record is audit metadata only and does
    not constitute cryptographic or OS proof of identity; actual enforcement
    rests on root-owned authorization files in
    `/var/lib/tiny-agent-lab-preprod-recovery/authorizations`, root-only
    administrative bootstrap creation, and `ubuntu`'s inability to write or
    modify authorization state.
  - Raw nonce is never stored (only salted SHA-256 digest `nonce_sha256`
    with `nonce_salt` verified via `hmac.compare_digest`). Each
    `request_id` is single-use across `consumed_request_ids` and
    `requests/<request_id>.json`. Helper replacement invalidates
    authorizations bound to the old digest. Expired, not-yet-valid, revoked,
    exhausted, interrupted, completed, malformed, or mismatched requests
    fail closed.
- **Closed operation allowlist:**
  - Read-only inspection/projection: `probe-prerequisites`,
    `compose-config`, `compose-ps`, `status-query`, `inspect`,
    `redis-healthcheck`.
  - Authorization state: `authorization-status`, `seal-authorization`.
  - Application mutation: `service-stop`, `service-create`, `service-up`
    (for application services; unused `service-start` is removed).
  - Redis mutation: `service-stop`/`service-create`/`service-up` on `redis`,
    and `container-rm` on `<project>-redis-1`.
  - Local HTTP verification: `local-http-get` and `local-http-post`
    (fixed smoke probe payload only). `local-http-post` creates an
    application smoke task and is therefore treated as
    application-mutation / ambiguity-capable (`MUTATION_STARTED`, without
    setting `REDIS_WRITE_ASSUMED`): any timeout, connection loss, HTTP
    error, truncated/malformed/oversized response, or helper failure
    classifies conservatively as `unknown_or_ambiguous_outcome`, interrupts
    the authorization and environment posture, blocks further mutations,
    and requires human review without automatic retry.
  No generic `run`, `exec`, `shell`, `python`, `docker`, `compose`,
  `read-file`, or `write-file` operations exist.
- **Response contract:** Helper emits exactly one canonical JSON line on
  stdout (`<= 262144` bytes) binding `schema_version`, `protocol`,
  `request_id`, `authorization_id`, `helper_sha256`, `operation`,
  `status` (`success`, `authorization_refusal`, `prerequisite_block`,
  `failure_before_mutation`, `failure_after_mutation_started`,
  `unknown_or_ambiguous_outcome`), `authorization_state`,
  `attempt_posture`, `environment_posture`, `audit_id`, `result`, and
  bounded sanitized `error`. Stderr stays bounded and non-secret.
- **Audit contract:** Root-owned `audit/<audit_id>.json` (`0600`, `nlink == 1`)
  is written for every accepted or refused request when the state root is
  available, binding `audit_id`, `authorization_id`, `request_id`,
  `candidate_id`, `manifest_sha256`, `helper_sha256`, `operation`,
  `authorization_decision`, `invoking_uid`, `real_uid`, `effective_uid`,
  `started_at`, `finished_at`, `result_classification`,
  `mutation_posture_before`, `mutation_posture_after`,
  `retained_lock_state`, `canonical_response_digest`, and bounded
  `error_classification`. Raw nonces, `.env` values, bearer tokens, raw
  Docker env, secret files, and unbounded HTTP bodies are never audited.
  Controller evidence retains returned `audit_id` and `helper_sha256`.

## Request Consumption Ordering and Crash Windows

Requests execute under an exclusive `flock` on `state/helper.lock` in
strict monotonic order:

1. Validate request, helper identity, filesystem trust, authorization, and
   non-replay (`request_id` absent from `consumed_request_ids` and
   `requests/<request_id>.json`).
2. Create `requests/<request_id>.json` exclusively (`O_CREAT | O_EXCL | O_NOFOLLOW`,
   `0600`) with `status = "accepted_dispatched"`, `fsync` file + `fsync`
   `requests/` dir.
3. Atomically replace `authorizations/<authorization_id>.json` (temp `O_EXCL`
   + `fsync` + `os.replace` + parent `fsync`) adding `request_id` to
   `consumed_request_ids` and setting `mutation_started` / `redis_write_assumed`
   if mutation-capable.
4. For mutation-capable operations, atomically replace `state/posture.json`
   recording `ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED` before launching any
   subprocess.
5. Execute the internal operation.
6. Finalize `requests/<request_id>.json`, `authorizations/<authorization_id>.json`
   (interrupting on mutation failure or ambiguous outcome), and
   `state/posture.json`.
7. Write `audit/<audit_id>.json` atomically before emitting stdout JSON.

Exact crash windows and fail-safe classifications (POSIX atomic replace +
`fsync` covers single-file durability, not cross-file ACID transactions):

- **Window 1 (before step 2 `O_EXCL` create):** Nothing recorded or launched.
- **Window 2 (after step 2, before step 3):** `requests/<request_id>.json`
  already exists with `"accepted_dispatched"`, so any replay of
  `request_id` fails closed; no subprocess launched.
- **Window 3 (after step 3, before step 4/5):** `request_id` is permanently
  consumed in both `requests/` and `authorizations/`; mutation flags are
  already set for mutation-capable operations; no retry occurs.
- **Window 4 (after step 4 during or right after subprocess execution):**
  `state/posture.json` holds `ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED` and
  `requests/<request_id>.json` remains `"accepted_dispatched"`; subsequent
  mutation requests refuse until human review clears the host posture,
  and SSH transport loss triggers `RunnerUnknownOutcomeError` on the
  controller, interrupting the retained lock.
- **Window 5 (after step 6, before step 7 or stdout flush):** State and
  authorization outcomes are already durable; controller transport loss on
  mutation-capable operations classifies as unknown outcome requiring
  human review.

## Target Prerequisites (`inspect` fail-closed gate)

Before emitting an `inspect` artifact or permitting `recover`,
`inspect` invokes `probe-prerequisites` via the configured SSH/Docker
bundle and fails closed (`BLOCKED: ...`) unless the persistent helper
satisfies all required target capabilities:

- verified installed helper identity (`helper_identity_verified is True`),
  filesystem trust (`filesystem_trust_verified is True`), and root
  execution (`euid == 0`) invoked from non-root SSH transport;
- supported `python3` (`>= 3.11`);
- `docker` CLI and `docker compose` v2 access;
- expected `linux/arm64` platform matching `--expected-arch`;
- validated target deployment `.env` (`0600`, or `0640` only when paired
  with explicit `expected_uid` and matching `expected_gid`) parsed as data
  using lexical/non-symlink/`O_NOFOLLOW` checks, guarded by automated
  parity tests against authoritative `parse_dotenv_bytes`,
  `parse_master_secret`, `validate_principal_config_registry`, and
  `verify_token`;
- non-secret structural validation of `secret_root` (generations layout,
  relative `current` symlink, `generation.json` shape, private permissions
  `0o077 == 0`, six required principal leaves without leaking secret bytes);
- clean `bundle_root` (`--project-directory`) without a conflicting `.env`
  inside the immutable Candidate Bundle;
- target-local loopback connectivity to `http://127.0.0.1:8080/health`
  from inside the target helper;
- clean JSON-only SSH stdout framing.

## Target-side projection and local wiring

- Raw output from `docker compose config --no-interpolate --format json`
  and `docker inspect` never crosses helper stdout. All projection happens
  target-side before serialization (`project_name`, `services` images/networks/
  volumes/ports, `mounts`, container IDs/names/states, volume metadata);
  `.Config.Env`, `environment`, `secrets`, and `.env` values are stripped.
- `ProductionDockerRunner` and `TargetHelperHTTPRunner` reuse the single
  fully configured `SystemSSHRunner` from `build_runner_bundle` so SSH
  port, identity file, known-hosts file, connect timeout, and authorization
  session bindings are preserved.
- Target-local application HTTP checks (`/health`, `/api/agents`,
  `/api/tasks/{id}/result`, `/api/tasks/{id}/collaboration`,
  `/api/tasks/{id}/children`, and the fixed smoke probe `POST /api/tasks`)
  are unauthenticated loopback calls (verified against
  `services/orchestrator/src/orchestrator/presentation/api.py`) executed
  inside the helper against `http://127.0.0.1:8080` with `ProxyHandler({})`
  and all 3xx redirects refused.
- Redis support healthcheck runs as an explicit closed helper operation
  translating to `docker exec <exact-redis-container> /bin/sh /usr/local/bin/redis-healthcheck.sh`.

## Mutation boundary and attempt vs environment posture

- `attempt_posture` describes only the current invocation
  (`READ_ONLY_THIS_ATTEMPT`, `MUTATION_STARTED_THIS_ATTEMPT`,
  `REDIS_WRITE_ASSUMED_THIS_ATTEMPT`).
- `environment_posture` records overall environment state separately
  (`NO_UNRESOLVED_PRIOR_LOCK_OBSERVED`,
  `UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED`,
  `ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED`, `RECOVERED_AWAITING_VERIFY`,
  `VERIFIED_CLEAN`, `LOCK_RETENTION_UNVERIFIED`).
- If a prior retained recovery lock records `active`, `interrupted`,
  `stale`, or unreadable/corrupt evidence, `inspect` remains
  `READ_ONLY_THIS_ATTEMPT` while setting `environment_posture` to
  `UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED`, `recover` refuses
  pre-mutation with `READ_ONLY_THIS_ATTEMPT-refused-unresolved-prior-lock`,
  and `verify` emits `refused-unresolved-lock`. No output implies that the
  global environment is safe merely because the current invocation performed
  no mutation.
- `MUTATION_STARTED` is set before the first application stop;
  `REDIS_WRITE_ASSUMED` is set before replacement Redis creation/start.
  Neither flag ever clears. There is no automatic retry, resume, recovery,
  cleanup, restart, or rollback (there is no rollback capability at all);
  `redis_state_rollback_safe=false` remains authoritative.

## Retained lock, ownership, and evidence

- **N2 Single-workstation lock:** The retained exclusive pre-production
  lock assumes a single governed operator workstation; it provides
  deterministic single-host exclusion rather than cross-workstation
  distributed locking.
- Lock acquisition, `heartbeat_lock`, `read_lock`, `mark_interrupted`, and
  `mark_completed` all receive `expected_uid` and `expected_gid` when
  configured.
- Evidence writes (`atomic_write_json`) validate both the target and its
  parent/ancestor directory chain lexically via `validate_evidence_parent`
  without `realpath` bypass: symlinks at the target, parent, or
  caller-controlled ancestors, non-directory parents, and world-writable
  parents are refused while preserving OS anchor handling.

## Recovery sequence (30 exact phases)

1. `verify-repo`
2. `verify-candidate`
3. `verify-bundle-contract`
4. `pre-recovery-evidence`
5. `validate-env`
6. `validate-identities`
7. `validate-inventory`
8. `acquire-lock`
9. `stop-applications`
10. `confirm-redis-running`
11. `stop-redis`
12. `remove-redis-container`
13. `confirm-volume-preserved`
14. `recreate-redis`
15. `wait-redis-health`
16. `redis-support-healthcheck`
17. `verify-persisted-state`
18. `recreate-orchestrator`
19. `wait-orchestrator-health`
20. `recreate-agents`
21. `wait-agent-registration`
22. `verify-images`
23. `verify-volume-attachment`
24. `verify-persisted-collaboration`
25. `functional-task`
26. `verify-local-ingress`
27. `verify-external-ingress`
28. `verify-cloudflared-noninterference`
29. `emit-recovery-evidence`
30. `mark-lock-completed`

Transitions accept exactly the next phase: no skips, no backward
moves, no duplicates, and nothing past the terminal seal.

## Installation, Replacement, Revocation, and Privilege-Hardening Migration

All installation, replacement, revocation, and migration steps are inert
until Tom separately authorizes host execution.

### Helper Installation / Replacement Requirements

1. Repository commit and source digest verification.
2. Host-side digest recomputation.
3. Root-created temporary destination file.
4. Exact ownership (`root:root`) and mode (`0755` executable, `0600` identity/state).
5. File `fsync`.
6. Atomic destination rename.
7. Parent-directory `fsync`.
8. Matching identity-record (`helper-identity.json`) and `state/installation.json` installation.
9. Non-mutating installed identity verification.
10. No active authorization.
11. No unresolved retained lock.
12. Preservation of the prior accepted helper until verification succeeds.
13. Invalidation of authorizations bound to the replaced helper digest.

No `ubuntu`-accessible install, update, replace, or delete operation exists.

### Safe Helper Removal Preconditions

- no active authorization;
- no unresolved retained lock;
- no active or ambiguous recovery;
- removal of the narrow `ubuntu` sudoers rule first;
- proof `ubuntu` can no longer invoke the helper;
- independently verified Tom administrative access;
- retained removal evidence.

### Privilege-Hardening Migration Sequence (Not Executed Here)

At least one verified administrative recovery route must remain available
at every migration step:

1. Install and verify the helper using Tom's controlled bootstrap authority.
2. Install and validate the narrow `ubuntu` sudoers rule using the host's `sudo-rs` `visudo`.
3. Verify helper-only authority and unauthorized-request refusal.
4. Verify Tom's independent administrative recovery route.
5. Remove `ubuntu` from the `sudo` group.
6. Retire `/etc/sudoers.d/90-cloud-init-users`.
7. Reconnect in a fresh `ubuntu` SSH session.
8. Prove `ubuntu` lacks arbitrary `sudo`.
9. Prove `ubuntu` lacks direct Docker access.
10. Prove `ubuntu` lacks protected deployment and authorization access.
11. Establish deliberate human-admin authentication for `tom`.
12. Validate that route in a separate retained administrative session.
13. Only then replace or retire `/etc/sudoers.d/91-tom-cloud-init`.

## Timeouts, streaming, Docker translation, and external HTTP

- Timeout hierarchy enforced before runner construction:
  `phase_timeout < 300` (default `<= 120`, strict bound `15..240` below the
  300s lock heartbeat interval), `connect_timeout < phase_timeout`,
  `http_timeout <= phase_timeout - 10`, and helper `inner_timeout = phase_timeout - 10`.
- Subprocess I/O uses `subprocess.Popen` with non-blocking `selectors`
  streaming and hard byte caps (`262144` bytes stdout, `65536` bytes stderr).
- Compose translation emits explicit argv arrays with `--project-name`,
  `--project-directory`, and `-f`, no `--build`, no `--remove-orphans`,
  no `compose down`, no volume removal, no `prune`, `--pull never` on
  service creation, `--no-interpolate` on `compose config`, and
  `docker exec <redis_container> /bin/sh /usr/local/bin/redis-healthcheck.sh`
  for Phase 16.
- `verify-external-ingress` runs exclusively from the operator Mac over
  `UrllibHTTPRunner` (HTTPS-only, explicit authority check, `ProxyHandler({})`,
  3xx redirects refused, bounded headers/body, no cookies, no retries).
- **N4 Offline helper verification:** Unit and integration tests exercise
  the persistent helper directly with fake Docker executables, mock HTTP
  responses, and temporary root-simulated trust trees without live SSH,
  sudo, Docker daemon, or network traffic.

## Scope

This amendment updates the Increment 5 design, adds the persistent
root-owned helper, authorization/replay/audit protocols, controller
transport adaptation, inert administrative planners/templates, and offline
negative/compatibility tests. It performs no live drill, makes no host or
bundle mutations, does not authorize Checkpoint 4B, claims no production
promotion acceptance, permits no cross-candidate rollback, and adds no
sixth increment.
