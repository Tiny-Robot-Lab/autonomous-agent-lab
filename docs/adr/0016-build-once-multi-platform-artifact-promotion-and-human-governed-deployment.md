# ADR-0016: Single-Candidate Multi-Platform Artifact Promotion and Human-Governed Deployment

**Status:** Accepted
**Accepted:** 2026-12-06
**Accepted by:** Tom Halsan
**Decision Type:** Architecture / Delivery / Release Governance
**Scope:** Tiny Agent Lab container build, candidate validation, artifact identity, pre-production deployment, and production promotion
**Q1 Resolution:** Original Q1 (durable Candidate Bundle carrier) was explicitly resolved as part of acceptance; the normative decision is in §5. Remaining deferred questions Q2 through Q4 are governed by §22.

> **Terminology.** "Single-candidate" means one governed candidate produced from
> one exact source commit, identified by one manifest digest. It does not mean
> byte-identical images across architectures: each multi-platform OCI index
> resolves to distinct `linux/amd64` and `linux/arm64` child manifests. The
> former title's "Build-Once" is retired because it overstated cross-architecture
> byte identity.

## 1. Context

Tiny Agent Lab currently uses a source-build deployment model.

The repository contains four application Dockerfiles:

- `services/orchestrator/Dockerfile`
- `services/worker/Dockerfile`
- `services/research_agent/Dockerfile`
- `services/analysis_agent/Dockerfile`

The current `compose.yaml` builds those application images locally from the
checked-out source tree. A second Research Agent runtime reuses the Research
Agent image.

The current CI workflow validates those Dockerfiles by building temporary local
images and exercising bounded import/runtime checks. CI does not currently:

- authenticate to a container registry;
- publish Tiny Agent Lab application images;
- record immutable application image digests;
- create a deployable candidate artifact;
- deploy to a pre-production environment; or
- promote a previously accepted artifact to production.

The existing deployment guidance treats `home-core` as the real-deployment
validation target and uses deliberate, human-mediated release deployment.

Tiny Robot Lab now has a distinct pre-production host, `home-core-dev`, running
on ARM64. Production `home-core` uses a different processor architecture. The
delivery model therefore needs to support both platforms from one governed
candidate without independently rebuilding nominally equivalent releases on
each environment.

The four application Dockerfiles currently use the floating base
`python:3.12-slim`, and the repository reconnaissance found no explicit
`amd64`, `x86_64`, `arm64`, `aarch64`, `TARGETARCH`, or `TARGETPLATFORM`
behavior. Multi-platform delivery is therefore plausible but unproven; native
per-platform verification remains mandatory (see §7 and §16).

Repository evidence confirms the candidate identity must extend beyond images.
`compose.yaml` bind-mounts deployment-relevant Redis support files into the
Redis container:

- `infrastructure/redis/redis-acl-entrypoint.sh`
- `infrastructure/redis/redis-healthcheck.sh`
- `infrastructure/redis/redis-mountinfo.sh`
- `infrastructure/redis/users.acl.template`

Deployment behavior additionally depends on Compose topology, health checks,
environment mappings, volume definitions, and secrets mappings. None of this
non-image content is captured by an image digest set alone.

The source topology also carries host-infrastructure concerns that must not
leak into release identity: `compose.yaml` defines a `cloudflared` service
using the mutable `cloudflare/cloudflared:latest` tag with a tunnel token, and
pins Redis only by the mutable tag `redis:7.4.12-alpine` with no digest.

Supply-chain baselines are currently loose and must tighten before production
promotion: CI references floating action tags (`actions/checkout@v7`,
`actions/setup-python@v7`), Dockerfiles float on `python:3.12-slim`, and
service requirements use ranges (for example `httpx>=0.28.1`,
`tavily-python>=0.8.5`). No `release-manifests` branch or other durable
candidate carrier exists in the repository today.

Docker documents multi-platform GitHub Actions builds combining `linux/amd64`
and `linux/arm64` into a multi-platform image manifest. GitHub Container
Registry supports Docker and OCI images, and repository-associated GitHub
Actions workflows can publish packages using `GITHUB_TOKEN`.

The architectural problem is therefore not merely how to deploy to
`home-core-dev`. It is how to establish a trustworthy relationship between:

- source accepted through repository governance;
- immutable built artifacts **and** the non-image deployment content that
  determines runtime behavior;
- real pre-production validation;
- explicit human acceptance; and
- production promotion.

The governing Tiny Robot Lab principle is:

> Trust but verify; keep the human in the loop.

A green CI run is evidence, not production authority. Likewise, a successful
pre-production deployment is evidence, not automatic production authority.

## 2. Decision

Tiny Agent Lab will adopt a single-candidate, validate, accept, and
promote-by-digest delivery model.

Application images will be built centrally as one governed candidate,
published as public immutable multi-platform OCI artifacts, packaged with all
required non-image deployment content in a hash-verifiable Candidate Bundle,
validated on `home-core-dev`, explicitly accepted by a human through a
technically bound acceptance record, and subsequently promoted to `home-core`
without rebuilding the accepted application artifacts.

Production deployment will remain explicitly human-governed and manual in v1.

No push, merge, CI success, pre-production success, tag, or GitHub Release
will independently authorize production deployment.

The four application packages will be public GHCR packages. Application images
contain no secrets, so deployment hosts will use anonymous read-only pulls and
will not store GHCR credentials.

## 3. Application Artifact Set

Tiny Agent Lab will continue to publish four separate application images:

- Orchestrator
- Worker
- Research Agent
- Analysis Agent

The second Research Agent runtime will continue to instantiate the same
Research Agent application image with different runtime configuration and
credentials.

The deployment architecture will not introduce a monolithic Tiny Agent Lab
application image merely to simplify promotion.

Each application image will be published as a multi-platform OCI artifact
supporting, initially:

```text
linux/amd64
linux/arm64
```

One governed candidate produces all four multi-platform indexes from one exact
source commit. Platform-specific child manifests contain different binary
layers appropriate to their architecture. Candidate identity therefore records
the top-level OCI index digest **and** each expected platform-child digest; it
never relies on a floating tag or an independently constructed host-local
image.

## 4. Artifact Registry

Tiny Agent Lab application artifacts will be published to GitHub Container
Registry as **public** packages, on the condition that application images
remain strictly secret-free.

GitHub Container Registry supports Docker and OCI container images and
organization-owned packages. The dedicated candidate-build workflow
authenticates for package publication using a job-scoped `GITHUB_TOKEN` with
`packages: write` only where required for publication.

Deployment hosts pull release artifacts anonymously and read-only. Hosts do
not store GHCR credentials because no credential is needed for public
read-only pulls and no host may hold publication authority.

The package model will use four independently identifiable application
packages.

Exact package names are an implementation decision, but they must:

- clearly identify Tiny Agent Lab;
- clearly identify the component;
- remain stable across releases;
- avoid encoding environment names such as `dev` or `prod` into artifact
  identity.

Environment is a deployment property, not an application-image property.

Mutable tags never confer deployment authority. The project must not publish
or use `latest`, `dev`, or `prod` as deployment-authoritative tags. If
convenience tags are retained, they are restricted to traceable candidate or
commit identifiers, and deployment tooling rejects tags as authority:
promotion resolves only exact digests recorded in an accepted Candidate
Manifest.

## 5. Candidate Bundle and Candidate Manifest

A Tiny Agent Lab deployment candidate is a **Candidate Bundle**: an immutable,
hash-verifiable package containing every input that determines release runtime
behavior, described by a versioned Candidate Manifest whose SHA-256 digest
(`manifest_sha256`) is the authoritative candidate identity.

The bundle exists because image digests alone do not determine behavior. The
release runs Redis support scripts, an ACL template, Compose topology, health
checks, environment mappings, volumes, and secrets mappings; all non-image
content in that set is bundled and hashed.

The Candidate Bundle contains at minimum:

| Content | Identity rule |
|---|---|
| Standalone release Compose document | SHA-256 recorded in the manifest; zero `build` keys; `cloudflared` omitted |
| Four application OCI index digests | One immutable index digest per image |
| Eight application platform-child digests | `linux/amd64` and `linux/arm64` child digest per image |
| Redis OCI index digest and both platform-child digests | Immutable digests; the human-readable Redis tag is metadata only |
| Redis support files (`redis-acl-entrypoint.sh`, `redis-healthcheck.sh`, `redis-mountinfo.sh`, `users.acl.template`) | Individual SHA-256 per file |
| Any other non-image deployment file the release Compose references | Individual SHA-256 per file |
| Rollback-compatibility metadata | See §11 |
| Provenance fields | Source commit, workflow run identity, workflow commit SHA |

Conceptually (illustrative shape, not the final schema):

```yaml
schema_version: 1
candidate_id: "2026-12-06-389ba9f"
source:
  commit: 389ba9f
  workflow_run: "123456789"
  workflow_commit: abc1234
images:
  orchestrator:
    index: sha256:1111
    linux_amd64: sha256:aaaa
    linux_arm64: sha256:bbbb
redis:
  tag: 7.4.12-alpine
  index: sha256:2222
  linux_amd64: sha256:cccc
  linux_arm64: sha256:dddd
release_compose_sha256: sha256:3333
files:
  redis-acl-entrypoint.sh: sha256:4444
  redis-healthcheck.sh: sha256:5555
  redis-mountinfo.sh: sha256:6666
  users.acl.template: sha256:7777
rollback:
  redis_state_rollback_safe: false
  redis_version: 7.4.12
  secret_contract_version: 1
```

Mutable tags may exist for human navigation, but they are never deployment
authority and never substitute for a recorded digest.

**Durable storage.** The Candidate Bundle and its acceptance record require a
durable, immutable, reviewable carrier. Workflow run artifacts alone are
insufficient because they expire.

**Pre-acceptance Candidate Bundle carrier (Q1, resolved at acceptance).**
Candidate Bundles are stored in candidate-specific, append-only directories
on a protected orphan branch named `release-candidates`. The intended layout
is conceptually:

```text
candidates/<candidate_id>/
  candidate-manifest.json
  compose.release.yaml
  SHA256SUMS
  runtime-support/
    redis-acl-entrypoint.sh
    redis-healthcheck.sh
    redis-mountinfo.sh
    users.acl.template
```

The exact schema and implementation details are finalized in Increment 1.
Existing candidate directories and their history must not be rewritten.
Force pushes and history rewrites are prohibited. Workflow artifacts may be
convenience outputs but are never the sole durable carrier. The branch and
branch commit are carriers, not deployment authority. Candidate authority
remains `candidate_id` plus `manifest_sha256`. Rejected or unaccepted
candidates must never pollute public release history.

**Human acceptance record.** Human acceptance is recorded on protected
`main`. The acceptance record binds at minimum: `candidate_id`;
`manifest_sha256`; the `release-candidates` carrier commit; the source
commit; validation evidence; and the human acceptance authority. Automation
must not create the human acceptance decision on Tom's behalf. The exact
acceptance-record schema and repository path are finalized in Increment 1.
Production deployment remains fail closed unless the exact acceptance record
matches the presented Candidate Bundle.

**Accepted long-term archive.** After acceptance, the same unchanged
Candidate Bundle is archived as an asset of an immutable GitHub Release.
Exact release timing remains governed by deferred Q2. An immutable GitHub
Release is a durable accepted archive and informational milestone. It does
not independently grant production authority. Acceptance and promotion remain
bound to `candidate_id` plus `manifest_sha256`.

**Retention invariant.** Current production and the three most recently
previously accepted production candidates remain protected. The protected
`release-candidates` directories, required image digests, acceptance records,
and accepted archives must not be deleted while protected by this invariant.
Unaccepted candidates may become cleanup-eligible after a bounded retention
period, but cleanup automation remains deferred under Q4: when introduced it
must be dry-run-first and acceptance-aware. No cleanup interval is hardcoded
here; there is not yet enough evidence to select one.

## 6. Build Authority

Application release artifacts will be built centrally through an explicitly
authorized GitHub Actions candidate-build workflow.

The workflow will:

- check out an exact source commit;
- run or depend upon the required repository verification gates;
- build each application image natively for `linux/amd64` and `linux/arm64`;
- assemble the per-image OCI indexes and publish the resulting multi-platform
  OCI artifacts to public GHCR;
- capture top-level index digests and both platform-child digests per image;
- assemble the Candidate Bundle, including the generated standalone release
  Compose document and hashes of all bundled non-image files; and
- emit the Candidate Manifest with its `manifest_sha256` identity.

Candidate-image creation requires explicit human initiation or another equally
explicit candidate-selection boundary. The candidate-build publication step
uses a dedicated workflow with job-scoped `GITHUB_TOKEN` permissions,
granting `packages: write` only where publication requires it.

The normal CI workflow may continue building disposable local images for
container-boundary testing.

CI validation images and deployable candidate images have different purposes:

```text
CI image
→ proves packaging/runtime properties
→ disposable
→ no deployment authority

candidate image
→ immutable published artifact
→ recorded by index and platform-child digests
→ eligible for governed deployment
```

An ordinary push to `main` will not automatically deploy to `home-core-dev`
or `home-core`, and will not automatically create a deployment candidate.

## 7. Multi-Platform Build Strategy

The supported platforms are:

```text
linux/amd64
linux/arm64
```

The primary strategy is distributed native builds on GitHub-hosted Linux
AMD64 and ARM64 runners, followed by OCI index assembly. QEMU remains a
documented fallback only if native ARM64 runner availability or project
eligibility changes; QEMU is not the selected primary strategy.

Candidate construction must independently verify both platform outputs: each
platform image must be built (or cross-built under the fallback) and its child
digest recorded. Sharing one top-level index digest across architectures does
not confer acceptance semantics by itself; the platform-child digests are
first-class acceptance evidence.

Before first production promotion, the four application images must receive:

- a native AMD64 container-start and bounded runtime smoke gate before
  production eligibility; and
- real ARM64 integration validation on `home-core-dev`.

Multi-platform build success alone does not prove semantic runtime parity.

## 8. Pre-Production Authority Boundary

`home-core-dev` becomes the primary Tiny Agent Lab pre-production and
integration-validation environment.

It will:

- pull application images by immutable OCI index digest, resolving the
  `linux/arm64` children;
- not build release application images locally;
- deploy exclusively from the standalone release Compose document in the
  selected, hash-verified Candidate Bundle under validation;
- use deployment-specific credentials and secrets;
- exercise real container boundaries;
- exercise real Redis behavior;
- exercise selected real provider integrations;
- exercise the Prototype Console;
- exercise the Cloudflare Tunnel/public ingress path only through host
  infrastructure, never through an application-Compose tunnel container;
- exercise reboot and recovery behavior when required by the release gate.

The intended public development hostname is:

```text
agents-dev.tinyrobotlab.com
```

Its application route is separate from the administrative DNS identity:

```text
home-core-dev.infra.tinyrobotlab.com
```

`home-core-dev` already treats `cloudflared` as host infrastructure. The
application release Compose must not own that lifecycle.

Pre-production validation produces evidence. It does not authorize production
by itself.

## 9. Human Acceptance Boundary

Production eligibility requires an explicit human acceptance decision bound to
an exact artifact identity. The accepted object is:

```text
candidate_id
+
manifest_sha256
```

The manifest digest transitively binds:

- source commit SHA;
- workflow run identity and workflow commit SHA;
- four application OCI index digests;
- four AMD64 and four ARM64 platform-child digests;
- Redis index and platform-child digests;
- standalone release Compose hash;
- hashes of all Candidate Bundle non-image files;
- rollback-compatibility metadata (see §11);
- relevant provenance fields.

Acceptance is recorded in an explicit human-authored acceptance record that
binds the exact `candidate_id` and `manifest_sha256` to the validation
evidence reviewed (pre-production results, gate outcomes, and any stated
exceptions or unvalidated capabilities).

Conceptually, the accepted object is therefore:

```text
candidate_id
+
manifest_sha256 (binding source, digests, release Compose,
non-image file hashes, rollback metadata, provenance)
+
validation evidence
```

It is not:

```text
branch main
```

or:

```text
tag vX.Y.Z
```

or:

```text
latest successful CI run
```

or any GitHub Release, however it is timed.

Production deployment tooling must fail closed unless:

- the exact acceptance record exists for the requested `candidate_id`;
- the Candidate Bundle presented matches `manifest_sha256`;
- every bundled file hash validates;
- image index and expected platform-child digests validate; and
- the production host resolves the accepted AMD64 children.

The human acceptance decision remains external authority over deployment
automation.

AI agents and automated workflows may gather evidence, identify
inconsistencies, prepare candidate material, and recommend acceptance or
rejection. They may not silently convert evidence into production
authorization.

A public GitHub Release is informational and is never deployment authority.
It may be created only after explicit human acceptance, or after verified
production promotion if the project prefers that timing. GitHub Release
creation must never trigger production deployment.

## 10. Production Promotion

After explicit acceptance, production deployment to `home-core` will use the
same accepted Candidate Bundle validated in pre-production.

Application images will not be rebuilt for production.

`home-core-dev` selects ARM64 child manifests and `home-core` selects AMD64
child manifests, but both deployments must originate from the accepted
top-level multi-platform image identities and must validate the expected
platform-child digest for their architecture.

Production deployment remains explicitly initiated and human-controlled. The
operator verifies the acceptance record, verifies `manifest_sha256` against
the bundle, and deploys by digest.

The initial architecture does not implement continuous deployment from `main`.

It does not implement automatic production promotion following:

- CI success;
- CodeQL success;
- candidate publication;
- successful pre-production deployment;
- successful UptimeRobot checks;
- successful application smoke tests; or
- creation of a GitHub Release.

Those events provide evidence or eligibility. They do not confer authority.

## 11. Rollback

Rollback will operate on previously accepted immutable Candidate Bundles
rather than attempting to reconstruct an earlier environment from mutable tags
or a historical source checkout.

A rollback target must identify a previously accepted exact candidate
(`candidate_id` + `manifest_sha256`).

Conceptually:

```text
candidate-N accepted
↓
candidate-N+1 accepted and deployed
↓
production defect discovered
↓
human selects candidate-N
↓
exact previous accepted bundle redeployed
```

Rollback is manual and human-controlled in v1.

**Redis state compatibility.** Redeploying a previous application digest set
does not automatically roll back Redis state. The Candidate Manifest therefore
carries explicit rollback metadata, at minimum:

- `redis_state_rollback_safe` (boolean);
- Redis version;
- Redis OCI index digest;
- Redis platform-child digests;
- `redis_acl_template_sha256`;
- `secret_contract_version`.

`redis_state_rollback_safe: true` on the active candidate asserts that restoring a compatible previously accepted candidate's application digest set against Redis state written by the active candidate, including its ACL template and secret contract, requires no restore or migration procedure.
That assertion requires evidence: identical Redis version and index digest,
identical `redis_acl_template_sha256`, identical `secret_contract_version`,
and either a prior successful restore rehearsal or an explicitly reviewed
compatibility statement. Any weaker claim must record `false` with the reason
and the required procedure.

Rollback must fail closed when:

- compatibility metadata is absent;
- the active candidate marks rollback unsafe;
- Redis or ACL differences require a documented restore or migration
  procedure that has not been completed;
- secret or credential contracts are incompatible; or
- the target is not a previously accepted exact candidate.

Redis persistence compatibility and other stateful rollback constraints remain
separately governed alongside this metadata.

## 12. Compose Responsibilities

The existing root `compose.yaml` remains the source-oriented local
development and container-validation topology unless a separately reviewed
implementation change requires otherwise.

Its `build:` definitions remain useful for:

- local development;
- CI packaging validation;
- container-security regression tests;
- source-bound experimental environments.

Release deployment must use a **generated standalone release Compose
document** packaged inside the Candidate Bundle. A Compose override layered
over the source file is rejected: overrides fail open through inherited
`build` keys, ambient source defaults, and silent drift between the reviewed
source file and the deployed topology.

The standalone release Compose must:

- contain zero `build` keys;
- omit `cloudflared` definitively;
- pin all four application images by immutable OCI index digest;
- pin Redis by immutable OCI index digest;
- refer only to Candidate Bundle-owned non-image support files and explicit
  host-owned secrets/state;
- fail validation if it contains an unpinned deployment image, a prohibited
  service, a missing digest, an ambiguous reference, or a local-build
  fallback.

Release tooling validates the standalone document against these rules before
any deployment proceeds; a violation fails closed and blocks promotion rather
than triggering a local rebuild.

## 13. Redis Artifact Governance

Redis remains a separately governed stateful infrastructure dependency.

The release must pin Redis by immutable OCI index digest and record both
supported platform-child digests (`linux/amd64`, `linux/arm64`). The
human-readable Redis tag (currently `7.4.12-alpine`) is metadata only: it
aids human navigation and must not appear as the deployment identity.

Redis upgrade remains a separate compatibility decision and requires the
existing ACL, AOF, persistence, replay, and deployment validations.

Application artifact promotion must not silently upgrade Redis. Any Redis
identity change arrives as a new candidate with fresh rollback metadata, and
rollback across a Redis identity change is governed by §11.

## 14. Cloudflare Tunnel Boundary

The generated standalone Tiny Agent Lab release Compose omits `cloudflared`
definitively. Tunnel daemons have a different lifecycle and trust boundary
from the application release artifact set: an application deployment must never
create, replace, stop, duplicate, or orphan the production tunnel.

For `home-core-dev`, `cloudflared` is host infrastructure rather than an
application container.

Before first production promotion, `home-core`'s public-ingress lifecycle
must be separated from the application release Compose for the same reason.
This ADR does not select the exact production tunnel packaging mechanism: a
later bounded `home-core` inspection will decide whether the separated
lifecycle uses a dedicated Compose project, a host service, or another
appropriate mechanism.

This ADR does not require migration of:

- Little Potato's packaging or tunnel arrangement, which remain outside this
  ADR's scope;
- any deployment environment to identical tunnel mechanics beyond the
  separation prerequisite above.

Infrastructure consistency must not override working environment-specific
trust boundaries without evidence that migration provides value.

## 15. Secrets and Registry Credentials

Application images must not contain deployment secrets. The published images
are secret-free, which is the basis for public GHCR publication with
anonymous read-only host pulls.

Candidate manifests must not contain secret values.

Registry credentials, provider credentials, runtime Redis credentials, tunnel
credentials, and similar secrets remain external to container images and
candidate manifests. The standalone release Compose refers to host-owned
secrets and state by explicit mapping; it never embeds secret material.

Any credential installed on `home-core-dev` or `home-core` must use least
privilege appropriate to its purpose.

No deployment host stores a registry credential: public read-only pulls
require none, and no host holds publication or deletion authority.

Any GitHub Actions credential used to publish candidate artifacts must be
bounded to the repository and package operation required for the build (see
§6).

## 16. Validation Requirements

Each candidate receives a mandatory per-candidate baseline. Gates that depend
on what changed run additionally when their trigger changes; documentation-only
changes must not pay for the full heavy suite, and no heavy gate may be
skipped for a change inside its trigger scope.

**Baseline (every candidate):**

- Candidate Bundle and manifest hash verification;
- expected index and platform-child digest verification;
- standalone release Compose validation per §12;
- Redis ACL and health validation against the real entrypoint, health gate,
  and ACL template;
- authenticated runtime validation;
- core General and Research smoke paths;
- native AMD64 published-image container-start and bounded runtime smoke
  gate;
- real ARM64 pre-production integration on `home-core-dev`.

**Change-triggered gates:**

- reboot and recovery validation when Compose, Redis, entrypoint,
  persistence, or startup behavior changes;
- collaboration smoke when orchestration, routing, delegation, barrier,
  recovery, or agent-runtime behavior changes;
- provider-specific live tests when provider integration behavior changes.

Before this architecture becomes production-authoritative, implementation
evidence must cover at least:

**Build**

- all four images successfully build for AMD64;
- all four images successfully build for ARM64;
- expected multi-platform manifests are published;
- immutable index and platform-child digests are captured;
- unexpected platforms are not represented as accepted targets.

**Repository integrity**

- candidate source commit is exact and recorded;
- candidate generation does not depend on an uncommitted local worktree;
- CI/container validation continues to function;
- existing restrictive runtime-image tests continue to pass.

**Pre-production**

- digest-pinned applications start on `home-core-dev`;
- Redis initializes with the intended ACL policy;
- application health succeeds;
- authenticated runtime behavior succeeds;
- required general and research flows succeed;
- governed collaboration smoke tests succeed where part of the candidate gate;
- restart/recovery behavior is validated as required;
- externally published development health succeeds once the route exists.

**Production promotion**

- production receives the accepted Candidate Bundle and digest set;
- deployment does not rebuild application images;
- architecture selection resolves to the expected AMD64 manifests;
- production health and release smoke tests pass;
- any unvalidated capability is stated rather than implied to have passed.

## 17. Observability and Evidence

Candidate creation, pre-production deployment, acceptance, production
promotion, and rollback should leave reviewable evidence identifying:

- candidate identifier;
- manifest digest;
- source commit;
- digest set;
- target environment;
- action performed;
- verification result;
- acceptance status where applicable.

Observability records do not themselves confer deployment authority.

A successful automated record cannot substitute for required human acceptance.

## 18. Security Properties

The design intends to establish the following properties:

**No production rebuild drift**

Production application artifacts are not independently rebuilt after
pre-production acceptance.

**Immutable deployment identity**

Deployment authority refers to Candidate Bundles identified by
`manifest_sha256`, binding image digests and every non-image input that
determines runtime behavior — not floating application tags.

**Platform-aware artifact identity**

AMD64 and ARM64 deployments derive from the same accepted multi-platform
candidate, with each host validating its expected platform-child digest.

**Human-controlled production authority**

Automation cannot silently promote candidates to production. Promotion
requires an existing human-authored acceptance record and closed validation
of the bundle presented.

**Least-privilege retrieval**

Runtime hosts use anonymous read-only pulls. No host holds publication
authority.

**Secret separation**

Runtime secrets remain outside application images and candidate manifests.

**Fail-closed release input**

Missing, ambiguous, or inconsistent candidate identity, an absent acceptance
record, or a bundle that fails hash validation prevents promotion rather than
triggering a local rebuild.

**Staged supply-chain controls**

Required before implementation:

- third-party GitHub Actions pinned to full commit SHAs;
- minimal job-scoped `GITHUB_TOKEN` permissions;
- exact source commit selection.

Required before first production promotion:

- base-image digest pinning for all application Dockerfiles;
- sufficiently locked Python dependency versions or an explicitly reviewed
  equivalent;
- candidate and bundle integrity validation;
- native platform verification per §7.

Safe to defer:

- advanced SBOM automation;
- Cosign or custom signing;
- richer SLSA and attestation hardening.

GitHub Artifact Attestations may be evaluated before first production
promotion but are not an ADR-acceptance blocker, and v1 introduces no custom
signing or key-management complexity without evidence.

## 19. Consequences

**Positive**

- Separates artifact construction from deployment.
- Prevents production from rebuilding nominally equivalent but unverified
  application images.
- Gives `home-core-dev` a meaningful pre-production role.
- Preserves human acceptance as a real, technically enforced architecture
  boundary.
- Supports heterogeneous ARM64 and AMD64 targets from one governed candidate.
- Makes rollback candidates explicit, including stateful compatibility.
- Captures non-image deployment behavior in the governed identity.
- Improves provenance between source, image, validation, and production.
- Provides a foundation reusable for future Tiny Robot Lab projects.

**Costs**

- Adds GHCR artifact lifecycle management.
- Adds multi-platform build complexity and native-runner capacity dependence.
- Requires registry publication design using public packages, anonymous read-only host pulls, and minimal job-scoped GITHUB_TOKEN publishing permission.
- Requires a Candidate Bundle and manifest contract.
- Requires a standalone release Compose generator and validator.
- Requires a durable bundle/acceptance carrier decision before
  implementation.
- Requires a retention policy protecting accepted rollback candidates.
- Requires explicit consideration of stateful dependencies during rollback.
- Requires production tunnel-lifecycle separation on `home-core` before
  first promotion.
- Creates additional CI consumption.

## 20. Alternatives Considered

### A. Continue building independently on each target host

Rejected.

This allows pre-production and production to build different binary artifacts
from nominally identical source and weakens the meaning of pre-production
acceptance.

### B. Deploy automatically after main CI succeeds

Rejected.

CI success is evidence, not deployment authority, and this removes the
intended human acceptance checkpoint.

### C. Automatically promote after home-core-dev tests succeed

Rejected.

Pre-production success establishes evidence and eligibility, not production
authorization.

### D. Publish architecture-specific releases independently

For example:

```text
orchestrator-amd64
orchestrator-arm64
```

Not preferred.

It complicates candidate identity and makes it easier for different
environment artifacts to drift conceptually.

A single governed candidate with recorded per-platform child digests is
preferred when validated as technically sound.

### E. Use mutable version tags as production authority

Rejected.

Tags may be useful for human navigation but do not provide the immutable
identity this architecture requires.

### F. Use QEMU cross-builds as the primary multi-platform strategy

Rejected as the primary strategy; retained as a documented fallback.

Native per-architecture builds give direct runtime confidence on each target
and avoid emulated-build failure modes. QEMU remains available only if native
ARM64 runner availability or project eligibility changes.

### G. Layer release deployment over source Compose with an override file

Rejected.

An override inherits `build` keys, ambient source defaults, and silent drift
between the reviewed file and the deployed topology. The generated standalone
release Compose with fail-closed validation is required instead.

### H. Replace all host infrastructure with containers for consistency

Rejected for this ADR.

Host-level DDNS, tunnel, monitoring, or other infrastructure has different
lifecycle and trust boundaries from the Tiny Agent Lab release artifact set.

### I. Introduce Kubernetes or another orchestrator

Rejected as unnecessary scope.

The current requirement is controlled Compose-scale artifact promotion, not
cluster orchestration.

## 21. Explicit Non-Goals

ADR-0016 does not decide or implement:

- automatic production deployment;
- autonomous AI release acceptance;
- Little Potato's future workload architecture;
- UptimeRobot configuration;
- Cloudflare Tunnel routing for `agents-dev.tinyrobotlab.com`;
- production tunnel migration implementation beyond the separation
  prerequisite in §14;
- migration of existing `home-core` tunnel packaging mechanics beyond that
  prerequisite;
- general secret-manager redesign;
- production secret-manager selection;
- Kubernetes;
- Redis clustering;
- multi-host Redis;
- zero-downtime application deployment;
- blue/green production deployment;
- canary production rollout;
- automatic rollback;
- dynamic agent collaboration;
- Execution Story;
- broader application architecture changes;
- multi-repository platform abstraction.

Any such change requires separate scope and appropriate review.

## 22. Bounded Deferred Open Questions

All architecture decisions that could be resolved now are normative in the
body above. Original Q1 (durable Candidate Bundle carrier) was explicitly
resolved as part of acceptance; its normative decision is in §5 and it is
not deferred. The questions below remain deferred, each with why deferral is
safe, the constraint that applies until resolution, and the latest decision
point. Original Q2 through Q4 labels are preserved unchanged.

**Q1. Resolved at acceptance.** Original Q1 asked for the exact durable
carrier for Candidate Bundles and acceptance records. It is resolved: the
normative pre-acceptance carrier (`release-candidates` orphan branch),
human acceptance record, accepted archive, and retention decisions are in
§5. Q1 is not deferred and carries no decision deadline.

**Q2. Should the informational GitHub Release be created after human
acceptance or after verified production promotion?**

- Why safe to defer: releases are never deployment authority and never
  trigger deployment under either timing, so the choice affects
  communication only.
- Constraint until resolved: no release may be presented as acceptance
  evidence or promotion authority.
- Decide by: before first production promotion.

**Q3. Which provenance mechanism applies: GitHub Artifact Attestations,
another bounded control, or attestations deferred?**

- Why safe to defer: v1 integrity rests on digest pinning, bundle hashing,
  and fail-closed validation, none of which depend on attestations; no
  custom signing or key management is introduced in v1.
- Constraint until resolved: no custom signing or key-management complexity
  without dedicated evidence and review.
- Decide by: evaluation before first production promotion; not an
  acceptance blocker.

**Q4. What automation, if any, cleans up unaccepted candidates and when?**

- Why safe to defer: the §5 retention invariant protects current production
  and the three most recent previously accepted production candidates
  regardless of automation.
- Constraint until resolved: any future automation must be dry-run-first
  and acceptance-aware; no hardcoded interval applies.
- Decide by: when artifact accumulation demands it, not before.

## 23. Five-Increment Implementation Contract

ADR-0016 implementation is governed by exactly five implementation
increments. Not four. Not six. This sequence is normative, not prospective,
tentative, or illustrative, and it is not subject to arbitrary expansion.

Implementation proceeds in separately reviewable increments with human
checkpoints. No implementation increment begins merely because the previous
increment's automated tests pass. No implementation begins automatically
through acceptance; Increment 1 requires a separately approved start.

### Increment 1: Candidate Bundle Contract and Release-Compose Validation

Scope:

- finalize the Candidate Manifest schema;
- finalize `candidate_id` plus `manifest_sha256` identity;
- finalize `release-candidates` carrier mechanics approved in Q1;
- finalize acceptance-record schema and location contract;
- record OCI index and platform-child digest fields;
- record Redis rollback metadata;
- generate standalone release Compose;
- hash Candidate Bundle files;
- implement fail-closed local and CI validators.

Stop point:

- contracts, generator, validators, and tests are reviewed and accepted;
- no application images are published;
- no host deployment begins.

### Increment 2: Native Multi-Platform GHCR Publication

Scope:

- native AMD64 build;
- native ARM64 build;
- OCI index assembly;
- four public, secret-free GHCR application packages;
- exact index and platform-child digest capture;
- native AMD64 published-image smoke verification;
- complete Candidate Bundle publication to the approved
  `release-candidates` carrier.

Stop point:

- one candidate is published and inspected;
- nothing deploys automatically;
- `home-core-dev` deployment does not begin automatically.

### Increment 3: home-core-dev Pre-Production Deployment and Validation

Scope:

- anonymous public GHCR pulls;
- Candidate Bundle and manifest verification;
- standalone release Compose deployment;
- ARM64 child-digest verification;
- Redis ACL and health validation;
- authenticated runtime behavior;
- General and Research smoke paths;
- collaboration checks when triggered;
- restart and recovery checks when triggered;
- public development ingress and monitoring acceptance where required for
  the environment.

Stop point:

- Tom reviews the complete pre-production evidence;
- no human acceptance record is created automatically;
- nothing touches `home-core`.

### Increment 4: Human Acceptance Mechanics and Production Promotion

Scope:

- human acceptance-record mechanics;
- fail-closed production authorization;
- fulfilment of the `home-core` ingress-lifecycle separation prerequisite;
- exact AMD64 digest verification;
- first deliberate promotion of an accepted candidate to `home-core`;
- production smoke, health, ingress, and required recovery validation;
- accepted Candidate Bundle archival using the Q2 timing decision.

Stop point:

- production is verified;
- Tom performs explicit production sign-off;
- no automatic promotion is introduced.

### Increment 5: Rollback and Retention Closure

Scope:

- manual rollback preflight;
- compatible rollback drill on `home-core-dev`;
- unsafe-rollback refusal;
- accepted-candidate retention protections;
- rollback documentation;
- cleanup-boundary documentation;
- operational closure of ADR-0016.

Stop point:

- Tom accepts rollback and retention evidence;
- ADR-0016 implementation is closed;
- no automatic rollback or cleanup is introduced merely by completing this
  increment.

### Five-Increment Cap

ADR-0016 has exactly five implementation increments. No sixth implementation
increment may be added merely to close accumulated review findings,
documentation notes, optional hardening, or deferred improvements.

A proposed change beyond the five increments requires Tom's explicit approval
and must be classified as one of:

- a newly discovered blocking architectural or operational need requiring a
  separately approved scope change; or
- separate post-ADR work outside ADR-0016.

The five increments must not be silently renumbered. No increment may be
split into additional implementation increments. The five increments must not
be merged into four.

### Finding-Disposition Rule

Implementation review findings must receive exactly one explicit disposition:

1. Fix within the current increment when the finding is in scope and needed
   for acceptance.
2. Assign to one already approved later increment when that increment already
   owns the boundary.
3. Record as separate post-ADR hardening when the finding is optional and
   safe to defer.
4. Explicitly accept the behavior or tradeoff when it is understood and does
   not violate ADR acceptance criteria.

A non-blocking finding does not automatically create another increment, a
release blocker, another architecture-review cycle, a sixth implementation
increment, or scope expansion of the current increment. No finding-only
increment is permitted under ADR-0016.

## 24. Acceptance Criteria for ADR-0016

ADR-0016 is ready for human acceptance only when:

- an independent architecture review has been completed;
- each review finding has been validated against the live repository or
  authoritative external documentation;
- blocking findings are resolved;
- non-blocking findings are explicitly dispositioned;
- open questions selected for deferral are documented with their resulting
  constraints;
- the final ADR clearly distinguishes artifact evidence from deployment
  authority;
- no wording implies automatic production authority that the architecture
  does not grant;
- Tom explicitly accepts the architecture.

## Recommendation

ADR-0016 is accepted by Tom Halsan on 2026-12-06, with original Q1 resolved
as the normative `release-candidates` carrier, acceptance-record, archive,
and retention decision in §5. Implementation is limited to exactly the five
increments under §23. No implementation begins automatically through
acceptance, and Increment 1 requires a separately approved start. Deferred
questions Q2 through Q4 remain governed by their documented constraints and
deadlines in §22.
