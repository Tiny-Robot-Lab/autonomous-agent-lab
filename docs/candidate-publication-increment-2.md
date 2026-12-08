# ADR-0016 Increment 2: Native Multi-Platform GHCR Publication

This document explains the Increment 2 candidate-publication workflow, the
evidence it produces, and the human settings actions it depends on. It builds
on the Increment 1 contracts in
[candidate-bundle-increment-1.md](candidate-bundle-increment-1.md) and does not
change them.

A successful run is **publication evidence only**. It does not accept a
candidate, authorize production, deploy to `home-core-dev` or `home-core`,
create a GitHub Release or tag, or delete, clean up, or restore packages.

## Initiation and source authority

`.github/workflows/candidate-publish.yml` runs only on `workflow_dispatch`, with
two inputs:

- `source_commit`: the exact full 40-character SHA of the current reviewed
  `main` commit;
- `dry_run`: boolean, default `true`.

Strict v1 source rule: the run must be dispatched from `refs/heads/main`, and
`source_commit == github.sha == github.workflow_sha`. If `main` has moved, the
run fails closed; there is no implicit "latest main" and no way for one
workflow revision to claim another revision's provenance. An ordinary push to
`main` never creates a candidate.

Exact-commit CI evidence: before any build, `select` reads the check runs for
`source_commit` (check name `Test and Lint`, GitHub Actions app id `15368`,
matching the required check in the `main` ruleset) with a job-scoped
`checks: read` token. The candidate fails closed unless every latest such run
for that exact commit is `completed` with conclusion `success`; missing,
pending, failed, cancelled, skipped, or otherwise unsuccessful evidence is
refused. This depends on the repository's existing CI rather than duplicating
its heavier Redis and container gates. `select` still runs `ruff check .` and
`pytest -q` on the checked-out commit.

`candidate_id` is `<UTC YYYYMMDD>-<first 12 hex of source>-r<run_id>`, derived
once in the `select` job (for example `20261206-86d7f16d35c9-r123456789`).

## Jobs

| Job | Runner | Token permissions | Runs when |
|---|---|---|---|
| `select` | `ubuntu-24.04` | `contents: read`, `checks: read` | always |
| `build` (4 components x 2 arches) | `ubuntu-24.04`, `ubuntu-24.04-arm` | `contents: read` | always |
| `dry-run-report` | `ubuntu-24.04` | none | `dry_run` only |
| `publish` | `ubuntu-24.04` | `contents: read`, `packages: write` | not `dry_run` |
| `smoke` | `ubuntu-24.04` | `contents: read`, `packages: read` | not `dry_run` |
| `bundle` | `ubuntu-24.04` | `contents: read` | not `dry_run` |
| `carrier` | `ubuntu-24.04` | `contents: write` | not `dry_run` |

Workflow default permissions are `{}`. Every action is pinned to a verified
full commit SHA; the candidate path uses only `actions/checkout`,
`actions/setup-python`, `actions/upload-artifact`, and
`actions/download-artifact`, plus tools already on the runner images. The
BuildKit builder image is pinned by OCI index digest.

### Native builds

Each matrix job checks out the exact source commit, refuses to run unless the
runner's machine architecture matches the target (no QEMU), and builds with
`--provenance=false --sbom=false` into a single-platform OCI archive. The
archive's manifest digest and declared platform are read and verified by
`scripts/candidate_registry.py archive-digest`. A native import check runs as
`10001:10001` with no network. On ARM64 this is build evidence only, not
ARM64 runtime or pre-production validation (that is Increment 3).

Disabling provenance and SBOM output keeps each application index to exactly
the two runtime-platform children. It does not decide ADR-0016 Q3.

### Dry run

`dry_run=true` is mechanically non-publishing: every job that holds a package
or write scope is skipped, no job logs in to a registry, and nothing writes to
any branch. `dry-run-report` copies each archive into a local OCI layout with
`skopeo --preserve-digests` and confirms the digest is unchanged. The dry run
is the required proof that native AMD64 and ARM64 runners are available.

### Publication and indexes

`publish` pushes each archive with `skopeo copy --preserve-digests` under a
candidate-traceable convenience tag `<candidate_id>-<arch>`, and requires the
pushed digest, the registry-served bytes, and the build digest to agree. It
then creates `<repository>:<candidate_id>` with `docker buildx imagetools
create` and validates the registry-served raw index: exactly one
`linux/amd64` and one `linux/arm64` child (`v8` or no variant), equal to the
built children, no other entries, no duplicates, consistent repository. The
four index digests must be pairwise distinct (accepted N4).

Package repositories:

- `ghcr.io/tiny-robot-lab/tiny-agent-lab-orchestrator`
- `ghcr.io/tiny-robot-lab/tiny-agent-lab-worker`
- `ghcr.io/tiny-robot-lab/tiny-agent-lab-research-agent`
- `ghcr.io/tiny-robot-lab/tiny-agent-lab-analysis-agent`

Tags are navigation only. `latest`, `dev`, `prod`, and other
environment-like tags are refused; the bundle and release Compose reference
images only by digest.

### AMD64 published-image smoke

`smoke` pulls each published `linux/amd64` child by digest on a native AMD64
runner, scans the image configuration for secret indicators, and runs the
same bounded import checks as the CI packaging gate as `10001:10001`. The
evidence names the exact digest tested. The bundle job refuses to proceed
unless passed evidence exists for every published AMD64 child.

### Candidate Bundle

`bundle` resolves the approved Redis identity (`redis:7.4.12-alpine` in
`compose.yaml`, recorded as `docker.io/library/redis`; any other tag fails
closed) from registry-served bytes, then calls the Increment 1
`candidate_bundle.py generate` twice and proves byte-identical regeneration.
It runs `validate-manifest`, `validate-compose`, `verify-bundle`, and a
bounded secret scan. Increment 2 candidates record
`redis_state_rollback_safe: false` with the reason "no previously accepted
production candidate exists against which Redis state rollback compatibility
can be established". The workflow artifact is a convenience copy, not the
durable carrier.

### Carrier

`carrier` appends the bundle to the protected orphan branch
`release-candidates` with `scripts/candidate_carrier.py publish`:

- if the branch does not exist (`ls-remote` exit code exactly 2), the first
  candidate becomes the orphan root commit; there is no README or empty
  bootstrap commit;
- before every push, the full branch history is audited: linear, add-only,
  regular files, exactly one new `candidates/<candidate_id>/` per commit with
  exactly the governed bundle files;
- the newly appended candidate receives full current validation (current
  manifest schema, current release-Compose semantics, governed mounts,
  hashes, closed inventory); every existing immutable entry is verified for
  preservation only — byte-identical integrity, hashes, inventory, and
  append-only position — without retroactively applying semantic rules
  introduced after its publication;
- preservation is not acceptance: a preserved historical entry is not
  approved, not deployable, and its historical syntax is not valid for new
  candidates;
- the Increment 1 `check-carrier` rule runs against the current tip;
- pushes never force; a stale or concurrently moved tip is rejected;
- after the push, the durable remote postcondition must hold: the remote
  branch head equals the pushed commit, the remote history appends exactly
  the new candidate, remote bytes equal the locally verified bundle bytes
  with the same manifest digest, and every pre-existing entry is unchanged;
  a local commit without a successful remote append is not publication
  success;
- the workflow step propagates publisher failure (`set -o pipefail` on the
  `publisher | tee` pipeline) and writes the evidence summary only after the
  publisher succeeds, so a failed durable append can never report success;
- a retry of an already-published candidate is a no-op only if byte-identical;
  same ID with different content fails.

Carrier jobs are serialized with a non-cancelling concurrency group. The
carrier commit is evidence; it is not acceptance and not deployment
authority. An incomplete publication never reaches the carrier.

## Human settings actions (Tom)

These are not performed by the workflow or by an agent.

1. **Before the first real publication**: create a repository ruleset
   "release-candidates carrier" targeting `refs/heads/release-candidates`,
   enforcement active, with **Restrict deletions** and **Block force pushes**,
   and no bypass actors. Do not add creation restrictions, update
   restrictions, a pull-request requirement, or required status checks: they
   would block the workflow's add-only push. The tooling enforces
   candidate-directory immutability.
2. **Before the first real publication**: confirm the organization allows
   public packages (Organization settings, Packages, Package creation).
3. **After the first real publication**, for each of the four packages:
   confirm "Manage Actions access" lists this repository, then use Danger
   Zone, Change visibility, Public. This cannot be reversed.

Anonymous pulls are not claimed until tested without credentials.

## Accepted tradeoffs

- **D5**: publishing with `GITHUB_TOKEN` gives the repository package-admin
  capability on the packages it creates. Increment 2 contains no package
  deletion, cleanup, or restoration behavior.
- **D9**: GitHub blocks deletion and non-fast-forward updates; deterministic
  tooling enforces candidate-directory immutability and stale-write refusal.
- A failed first publication may leave incomplete private or unreferenced
  GHCR material. It fails closed, never reaches the carrier, and is not
  cleaned up automatically.

## Local verification

All tests are offline and deterministic:

```bash
.venv/bin/python -m pytest -q tests/test_candidate_registry.py \
  tests/test_candidate_publication.py tests/test_candidate_carrier.py \
  tests/test_candidate_publish_workflow.py
```

Workflow-structure tests prove structure only. They are not evidence that any
workflow has run, that runners are available, or that anything was published.
