# Pre-Production Same-Candidate Recovery Tooling (ADR-0016 Increment 5, Checkpoint 2)

Operator-side recovery controller for the exact same-candidate
pre-production sequence. The public CLI exposes exactly three verbs:
`inspect`, `recover`, and `verify`. Production runners implement real,
bounded execution over `subprocess.Popen` (with incremental streaming byte
caps), hardened non-interactive OpenSSH stdin transport carrying an
unprivileged ephemeral stdlib-only Python helper, and operator-side
HTTPS `urllib` verification. All automated validation remains offline:
tests inject fakes or mock low-level process/network boundaries, and no
live SSH, Docker, HTTP, Cloudflare, or host mutation occurs during this
checkpoint.

## Ephemeral unprivileged helper transport

- Fixed remote command: `python3 -I - v1.<bounded-base64url-request-token>`,
  executed strictly as the unprivileged SSH operator account (never
  through privilege escalation or interactive login shells).
- `HELPER_SOURCE` is fixed reviewed Python standard-library-only text
  transmitted over OpenSSH standard input and never installed or persisted
  on the target host.
- Every artifact (`inspect`, `recover`, `verify`) records its canonical
  non-self-referential artifact digest along with the pinned
  `manifest_sha256`, `HELPER_PROTOCOL_VERSION`, and
  `HELPER_SOURCE_SHA256`; handoffs verify digest and helper identity
  before execution.
- Request tokens use canonical non-secret JSON (`<= 4096` bytes, no padding,
  no leading `-`, strict alphabet `v1.[A-Za-z0-9_-]+`, duplicate keys and
  unknown operands refused). Target secrets, `.env` values, bearer tokens,
  and prompts never appear in request tokens, argv, logs, errors, or
  artifacts.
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
  `REDIS_WRITE_ASSUMED`), interrupts the retained lock, and requires live
  human review before any later action (no automatic retry or rollback).

## Target prerequisites (`inspect` fail-closed gate)

Before emitting an `inspect` artifact or permitting `recover`,
`inspect` invokes `probe-prerequisites` via the configured SSH/Docker
bundle and fails closed (`BLOCKED: ...`) unless the unprivileged SSH
operator account satisfies all required target capabilities:

- supported `python3` (`>= 3.11`) without privilege elevation;
- non-elevated `docker` CLI and `docker compose` v2 access;
- expected `linux/arm64` platform matching `--expected-arch`;
- readable target deployment `.env` (`0600`, or `0640` only when paired
  with explicit `expected_uid` and matching `expected_gid`) parsed as data
  using lexical/non-symlink/`O_NOFOLLOW` checks, guarded by automated
  parity tests against authoritative `parse_dotenv_bytes`,
  `parse_master_secret`, `validate_principal_config_registry`, and
  `verify_token`;
- non-secret structural validation of `secret_root` (generations layout,
  relative `current` symlink, `metadata.json` shape, private permissions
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
  port, identity file, known-hosts file, and connect timeout are preserved.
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
  `HELPER_SOURCE` directly via local `python3 -I - v1.<token>` using fake
  executables, mock HTTP responses, and temporary filesystem trees without
  live SSH, Docker daemon, or network traffic.

## Scope

Checkpoint 2 implements the complete controller, unprivileged ephemeral
helper protocol, production runners, and offline/mocked verification suite.
It performs no live drill, makes no host or bundle mutations, claims no
production promotion acceptance, permits no cross-candidate rollback, and
adds no sixth increment.
