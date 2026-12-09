# ADR-0016 Increment 4 Checkpoint 2: Production-Authority Mechanics

This document explains the Checkpoint 2 repository mechanics. It does not
change ADR-0016, does not create an acceptance record, does not authorize
production, and does not deploy anything.

Checkpoint 2 is a bounded, host-neutral, fail-closed foundation. The actual
home-core topology, Redis volume identity, Cloudflare Tunnel packaging, and
maintenance-page mechanism remain unknown until a separately authorized
read-only host inspection after Checkpoint 3. No host facts are encoded here.

## Scope and stop boundary

Checkpoint 2 owns only repository mechanics and tests:

- canonical acceptance-record location;
- immutable explicit main-commit authority input;
- semantic carrier binding under current admission rules;
- bounded validation-evidence convention;
- read-only authorization command;
- inert mutation boundary;
- deployment-lock contract (validation and state only);
- maintenance-mode prerequisite state machine;
- AMD64 production identity plan;
- unsafe-rollback, supply-chain, Q2, and Q3 prerequisite representation.

Explicit non-capabilities at Checkpoint 2:

- no production mutation, deployment, or promotion;
- no SSH, Docker, Cloudflare, host, credential, or routing changes;
- no GitHub Release, tag, branch push, or pull request;
- no automatic acceptance and no automatic promotion;
- no real acceptance record and no real evidence;
- no lock creation on any host and no automatic stale-lock deletion;
- no maintenance-page implementation and no tunnel mechanism selection;
- no rollback execution (Increment 5 owns the drill and closure).

Human gates after this checkpoint remain: independent review of Checkpoint 2,
a separately authorized read-only host inspection, Checkpoint 3 review, and
explicit production sign-off by Tom. This command never makes the production
decision for Tom.

## Canonical acceptance path

Explicit main-commit location (deterministic, derived from the candidate ID):

```text
release/acceptances/<candidate_id>.json
```

Rationale: the path keeps human acceptance on protected `main`, separate
from Candidate Bundles and separate from the `release-candidates` carrier
branch. Bundles carry release inputs; the carrier carries publication
evidence; acceptance lives only at the canonical main path.

Helpers in `scripts/candidate_authority.py`:

- `canonical_acceptance_relative_path(candidate_id)` derives the one path;
- `validate_canonical_acceptance_path(path)` refuses traversal, malformed
  IDs, alternate paths, ambiguous discovery inputs, and anything outside
  `release/acceptances/`.

No acceptance record was created by this checkpoint. Tests use synthetic
`SYNTH` fixtures only.

## Explicit main-commit authority input

Production authorization is built around an explicit immutable main commit,
never a moving worktree or branch tip. Local inspection proves exact commit
identity, the tracked canonical path, record bytes at that commit, and local
object relationships. It does not prove current GitHub branch protection,
ruleset configuration, or reachability from protected origin/main. GitHub
branch-protection confirmation remains a later human/repository-governance
prerequisite before production promotion; no network branch-protection check
is performed here.

- `acceptance_bytes_at_commit(repo, main_commit, candidate_id)` reads only
  `git show <commit>:<path>` bytes after validating the SHA shape, the
  candidate ID, and the `ls-tree` entry (exactly one `blob` with mode
  `100644` or `100755`). Symlinks, submodules, missing files, ambiguous
  results, and oversized content fail closed.
- Tracked modifications, untracked files, and arbitrary local files can never
  substitute: the worktree is never read for authority inputs.
- `require_clean_worktree(repo)` fails closed on tracked or untracked drift so a
  dirty tree cannot silently affect the authorized inputs. `--allow-dirty-
  worktree` never converts worktree observations into candidate-bound evidence.
- All Git access uses explicit argument arrays, a pinned locale (`LC_ALL=C`,
  `LANG=C`), a controlled environment (denied `GIT_*` overrides,
  `GIT_NO_REPLACE_OBJECTS=1`, `GIT_CONFIG_NOSYSTEM=1`,
  `GIT_TERMINAL_PROMPT=0`), bounded output, explicit timeouts, and
  fail-closed errors. `OSError` and timeouts fail closed as sanitized
  authority errors. SHA-256 object IDs remain fail-closed; general SHA-256
  repository support is post-ADR hardening. No network is required.

Caller-supplied local files are never authoritative. The API accepts only
`repo + main_commit + candidate_id`.

## Carrier semantic binding

`verify_carrier_binding(...)` proves, for an explicit carrier commit:

- the commit exists locally;
- it is an ancestor of (or equal to) the tip resolved from exactly one of
  `refs/heads/release-candidates` or `refs/remotes/origin/release-candidates`,
  so a later tip with newer candidates keeps the accepted ancestor valid while
  a commit outside the governed history is refused; shorthand spellings,
  suffix matches, and caller-defined mirrors are refused, and adding another
  authoritative mirror requires a separately reviewed contract change;
- the exact `candidates/<id>/` directory exists at that commit with exactly
  the closed governed inventory of regular files (extra, missing, or
  symlinked files fail; both `ls-tree` results are return-code checked);
- the materialized bytes validate under the *current* admission contract
  (`verify_bundle_for_current_admission`), never preservation-only review,
  so a rewritten or historically shaped bundle is refused;
- the manifest recomputes to the accepted `manifest_sha256`;
- the source commit matches the acceptance record;
- a separately presented bundle, when supplied, contains exactly the governed
  inventory with byte-identical contents (extra files, missing files,
  symlinks, unexpected directories, and non-regular entries fail).

The distinction between current admission (new candidates) and preservation
(existing immutable entries) is preserved. Production eligibility for the
current candidate requires the corrected, currently admissible bundle
semantics, not preservation-only acceptance.

Carrier-ref stability is enforced with two local observations of the exact
validated ref string (`verify_carrier_binding` and `authorize_production_candidate`
each resolve before lineage/content work and again after all carrier
materialization and validation, using the same bounded Git wrapper with
return-status checks and full-SHA validation). Equal tips pass, including a
tip that already contained later candidates before the operation; a moved,
disappeared, malformed, or failed second resolution fails closed with no
retry, no partial success result, and a bounded sanitized error that echoes no
Git output or secrets. All content decisions use immutable commit IDs. This
local guard does not prove remote freshness or current GitHub branch
protection.

## Evidence convention

Schema-v1 stays a non-empty list of non-blank strings. Checkpoint 2 adds a
bounded, additive convention in `validate_evidence_convention(...)` used for
production authorization only:

- every entry starts with an allowed category
  (`bundle-manifest`, `carrier`, `pre-production`, `amd64-smoke`,
  `arm64-integration`, `ingress`, `recovery`, `exception`);
- required baseline categories (`bundle-manifest`, `pre-production`,
  `amd64-smoke`) must all be covered;
- at most 32 entries, each at most 2000 bytes, with no control characters;
- every entry binds `candidate_id` and `manifest_sha256` as substrings;
- every entry names a strict immutable or repository-controlled reference
  (`carrier:<40-hex>`, `commit:<40-hex>`, `run:<1-20 digits>`,
  `sha256:<64-hex>`, `digest:sha256:<64-hex>`,
  `refs/heads/release-candidates`, or `refs/remotes/origin/release-candidates`);
- traversal (`..`), fragments (`#`), control characters, broad `digest:...` or
  `refs/...` tokens, and mutable or ungoverned branch tips fail closed;
- no duplicate entries, no duplicate singular categories, and no conflicting
  `PASS` plus `FAIL`/`EXCEPTION`/`UNVALIDATED`/`SKIPPED` outcomes for one
  category;
- every entry states `PASS`, `FAIL`, `EXCEPTION`, `UNVALIDATED`, or
  `SKIPPED` explicitly, so unvalidated capabilities cannot be implied;
- at least one `pre-production` entry records an accepted `home-core-dev`
  `PASS`;
- `exception` entries are accepted but surfaced in `exceptions`, never
  counted as passes.

Free prose, wrong bindings, unresolved references, missing baseline
categories, oversize lists, and unsafe references fail closed. Schema-v1 is
unchanged. No real evidence for the current candidate is created here.

## Read-only authorization

```bash
.venv/bin/python scripts/candidate_authority.py authorize \
  --repo . \
  --main-commit <40-hex> \
  --candidate-id <id> \
  --manifest-sha256 <64-hex> \
  --carrier-ref refs/heads/release-candidates \
  [--maintenance-state normal] \
  [--lock-file <path>] \
  [--bundle-dir <path>] \
  [--allow-dirty-worktree] \
  [--output <path>]
```

The command requires explicit identities and never infers `latest`,
implicit candidates, mutable tags, or branch tips. Only
`refs/heads/release-candidates` and `refs/remotes/origin/release-candidates`
are accepted. It validates the canonical record, explicit main-commit
provenance, exact carrier history and contents, bundle integrity, canonical
digest, release Compose contract, expected application and Redis AMD64
identities, rollback metadata presence, and the mandatory prerequisites. It
performs no pulls, no `docker compose` operations, no ref or worktree
mutation, no credential use, and no host operation. GitHub branch-protection
confirmation remains a later human prerequisite. Output is deterministic JSON
plus one human line that distinguishes a valid record, eligibility for later
preflight, and the fact that promotion was not executed and not authorized by
this command. Failures exit nonzero. Errors avoid secret values.

## Mutation boundary

`request-mutation` exists only as a structural, inert boundary. It always
refuses with a not-yet-authorized result and contains no SSH, Docker,
Cloudflare, or home-core behavior. Exact identity values remain mandatory
in any future interface.

## Deployment-lock contract

`scripts/candidate_production_guards.py` defines validation and state
semantics only. No lock is created on any host.

States: `free`, `active`, `stale-requires-review`, `completed-identical`,
and `conflicting`. Interrupted evidence and stale heartbeats require human
review. `refuse_stale_lock_deletion()` makes automatic clearing impossible
by construction.

Timing hints `stale_seconds` (threshold duration) and `heartbeat_age_seconds`
(age since heartbeat) are optional caller-supplied seconds, not persisted
timestamps; `None` means no heartbeat evidence. When supplied, each must be an
actual `int` (`type(value) is int`, so `True`/`False` are refused) with
`value >= 0`; zero is valid, strings, floats, negatives, and malformed values
fail closed as `GuardError` before any order comparison, and there is no upper
bound in the current contract.

## Maintenance-mode prerequisite

Maintenance is a host-neutral state machine with no application-owned or
tunnel-owned mechanism:

```text
normal -> maintenance-requested -> maintenance-active-verified
  -> mutation-permitted -> restoration-requested -> normal-restored-verified
  -> normal
```

with `verification-failed` remaining in maintenance. Transitions into
externally verified states require `external_verification=True`: public,
host-independent proof observed from outside the application being
updated. Application mutation is permitted only in `mutation-permitted`.
Illegal transitions fail closed. The application release, production
tunnel, and maintenance response keep separate lifecycle boundaries.

No maintenance page, Cloudflare change, DNS change, or Compose-owned
routing is introduced here.

## AMD64 identity plan

`expected_amd64_identities(manifest)` reuses the manifest contract and
returns the exact expected `linux/amd64` child digests for orchestrator,
worker, research agent, analysis agent, and Redis. Both Research Agent
runtime containers verify against the one accepted Research Agent image
identity; no second identity is introduced.

## Unsafe-rollback limitation

The current candidate declares `redis_state_rollback_safe: false`. The
authorization layer models this as a mandatory unresolved prerequisite with
six required future evidence items (production-state preservation, Redis
protection, permitted versus prohibited retreat, post-write stop
conditions, maintenance continuity, and operator review). A valid
acceptance record never proves rollback safety. Increment 5 owns the drill
and closure.

## Unresolved production prerequisites

- Supply chain: base-image digest pinning, locked Python dependencies,
  bundle integrity, and native platform verification are explicit
  prerequisites. Base-image and dependency findings are advisory worktree
  observations only; they never establish candidate-bound compliance, and
  candidate-bound closure requires immutable-source evidence. Floating
  `python:3.12-slim` bases and ranged requirements keep the first two
  unsatisfied; fixing them would change Dockerfiles, images, manifests,
  Compose, or bundle bytes, so the existing candidate cannot be retroactively
  repaired and a new candidate would be required.
- Q2 (archive timing) and Q3 (attestation disposition) are modeled as
  unresolved human decisions with advisory-only recommendations. Nothing
  here decides them for Tom.
- Q2/Q3, maintenance, lock, rollback, and supply-chain items are reported
  in the authorization result without silently deciding or satisfying them.

## Stage 0 Work Package 0B: host-neutral preflight contracts

Work Package 0B adds deterministic, host-neutral validation contracts in
`scripts/candidate_production_guards.py`, covered by
`tests/test_candidate_production_guards.py`. 0B defines validation only:

- host-owned Redis secret-root structural validation over an explicitly
  supplied root and Candidate Bundle root (fail-closed; never emits
  secret values; expected UID/GID are optional validator inputs compared
  against `lstat` facts, never chowned; omitting both means ownership was
  not assessed, and such a result alone is not sufficient production
  preflight evidence — later production tooling must supply both);
- resolved release-model validation over caller-supplied facts: exactly
  one volume identity (`redis_data` resolving to
  `autonomous-agent-lab_redis_data`), exactly one network identity
  (`agent_net` resolving to `autonomous-agent-lab_agent_net`), and exactly
  the seven approved secret mappings at the selected current generation
  (additional, duplicate, or ambiguous identities fail closed);
- Redis single-writer/volume assessment over caller-supplied facts
  (`pre-transition`, `transition`, and `post-transition` postures on the
  exact `autonomous-agent-lab_redis_data` volume at `/data`; every
  attachment must carry an explicit recognized Redis role,
  `redis-current` or `redis-replacement`);
- Docker command-policy validation over structured `DockerOperation`
  descriptions (a passing result means only "not prohibited by this 0B
  safety contract", never execution authority; a passing `pull` check
  establishes only operation shape and digest pinning, never that the
  image is governed, accepted, authorized, or production-eligible);
- SAFE-ABORT-ready versus POST-WRITE-assumed classification over an
  explicit five-service running/stopped mapping (`orchestrator`, `worker`,
  `research-agent`, `research-agent-2`, `analysis-agent`; any running
  service means POST-WRITE-assumed and nothing can downgrade it; no
  orchestration, no mutation, no rollback).

0B is host-neutral and non-mutating: it never SSHes, invokes Docker,
touches host paths, reads production secrets, creates locks, mutates
Redis or Docker state, or deploys anything. Filesystem checks use
check-then-read `lstat` discipline, which reduces but does not eliminate
symlink race risk; no `O_NOFOLLOW` hardening is claimed. The 4096-byte
secret-leaf bound is intentionally stricter than the current container
runtime as fail-closed preflight hygiene. The identity set, secret
format, generation metadata rules, and secret leaves deliberately mirror
the generator, entrypoint, and 0A release contracts without importing
them; the duplication risk is recorded for later bounded Increment 4
hardening. Later production tooling may gather host facts and pass them
into these contracts. A successful resolved-model result is
environment-specific preflight evidence only: it is not Candidate Bundle
identity, not acceptance authority, and not production authorization.
0B does not create locks, implement deployment, or resolve Q2/Q3.

## Stage 0 Work Package 0C: deployment-lock file lifecycle

Work Package 0C adds a deterministic, fail-closed deployment-lock file
lifecycle in `scripts/candidate_production_guards.py` (covered by the 0C
section of `tests/test_candidate_production_guards.py`). It operates only
on caller-supplied paths; tests use temporary directories exclusively.
Stage 0 never creates the canonical production path:

```text
/opt/tiny-agent-lab/operations/production-lock.json
```

Lifecycle rules:

- atomic exclusive acquisition with `O_CREAT | O_EXCL` semantics at the
  exact supplied path; an existing path in any form (regular file,
  symlink, directory, or other object) refuses, is never followed, and is
  never overwritten. The supplied parent must pre-exist and every
  existing ancestor component at or below the stable platform anchor must
  be a real directory: symlinked or non-directory ancestors refuse
  without being resolved through. OS-level aliases above
  caller-controlled components (for example `/var` on macOS) do not
  cause false refusals. This is a check-then-use host-trust control, not
  protection against a concurrently adversarial host;
- lifecycle records bind all nine fields (`schema_version`, `lock_id`,
  `candidate_id`, `manifest_sha256`, `holder`, `status`, `acquired_at`,
  `updated_at`, `detail`); the holder is the structured
  `operator@host:operation` identity, timestamps are canonical UTC
  `YYYY-MM-DDTHH:MM:SSZ`, and detail is non-blank, bounded, and
  single-line;
- new files are created with exactly mode `0600` (production expectation
  `0600` owned `root:root`); expected UID/GID are explicit inputs compared
  against `lstat` facts and never changed; supplying only one refuses, and
  omitting both records an explicitly unassessed result that is
  insufficient for production on its own. The parent directory is never
  created, chmodded, or chowned here; production parent ownership/mode
  enforcement belongs to later host tooling;
- atomic heartbeat/status updates (`active -> active`,
  `active -> completed`, `active -> interrupted`, plus reviewed
  `interrupted -> interrupted`) via a private same-directory temporary
  file, pre-replacement reconfirmation, optimistic concurrency on the
  prior `updated_at` revision, and strictly forward timestamps; the
  canonical lock never disappears during a successful update. Temporary
  files live beside the canonical lock under a bounded operation-owned
  name, are created exclusively (never truncating or following a
  pre-existing path), and only the current operation's own temporary file
  may be removed, never the canonical path;
- v1 operates with exactly one updater process per acquired lock;
  expected-revision checks and pre-replacement reconfirmation are
  best-effort optimistic revision checks against stale sequential
  callers, not atomic interprocess compare-and-swap. A last-window race
  between reconfirmation and replacement remains if a second updater
  process writes concurrently, which the v1 operational contract
  prohibits; multiple updater processes require a future separately
  reviewed stable serialization mechanism;
- the heartbeat interval is 300 seconds and the stale threshold is 3600
  seconds; a heartbeat is one deterministic operation only (no background
  thread, scheduler, daemon, or timer) and is expected at each stage
  transition and at least every 300 seconds during longer operations;
- existing locks are read through a bounded, non-mutating, non-following
  path and classified by composing with the existing `classify_lock`
  semantics; stale, interrupted, completed, and released evidence is never
  automatically deleted, released, or recovered, and there is no
  `mark_released` operation;
- a retained record keeps the canonical path occupied: semantic
  `free` (for example a released record) does not mean the exclusive path
  may be overwritten, so reuse requires an explicit human
  archival/removal procedure outside this work package. An occupied path
  refuses without parsing or overwriting even when its content is
  malformed, empty, partial, or oversized;
- every success result carries the lock non-authority note: evidence only,
  not acceptance, authorization, mutation permission, or sign-off.

Durability evidence (not a crash-consistency claim): the implementation
uses exclusive create, writes full canonical bytes before completion (a
zero-length write fails closed instead of looping), fsyncs the file and
the parent on the success path, updates through same-directory temporary
files plus `os.replace`, and preserves canonical evidence instead of
automatically deleting it after reported failure. Failure-injection
tests cover open/create failure, short and zero writes, partial-write
failure, file and parent fsync failure, post-create verification
failure, temporary-file collision/symlink/write/fsync failure,
reconfirmation mismatch, replacement failure, and post-replacement
parent-fsync and verification failure. No claim is made about crash
consistency on every filesystem, atomic interprocess CAS, elimination
of all TOCTOU, guaranteed persistence despite hardware/filesystem
failure, or complete failure coverage.

0C does not mark Stage 0 complete, does not implement 0D supply-chain
closure, and claims no production readiness.

## Later human gates

Checkpoint 2 ends at implementation, local validation, self-review, and
this evidence report. Later work requires separate authorization:
Checkpoint 3 review, read-only host inspection, production preflight,
deliberate promotion, smoke/health/ingress/recovery validation, archival
under the Q2 decision, and explicit production sign-off.
