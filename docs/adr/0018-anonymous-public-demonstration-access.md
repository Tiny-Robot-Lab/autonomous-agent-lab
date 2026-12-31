# ADR 0018: Minimal Anonymous Public Demonstration

Status: Accepted
Date: 2026-12-31
Target: a potential v0.6.6 release
Related issue: none yet
Supersedes: none

Accepted by the maintainer on 2026-12-31 (revision R3.2). **This is the public edition**, not
the accepted original: the shutoff and rollback section is condensed to its requirements, and
operational steps are kept privately. The architecture is unchanged. SHA-256 of the accepted
original, which is not in this repository:
`8c539c06a85da05b10809a5bb84cacd05bdd56475f7fc82fbff9a4f929cdbf27`.

## Context

Visitors without an account should be able to submit a bounded demonstration task
and read their own result. This is a small, non-commercial learning demonstration.

In v0.6.5, task creation has no quota, task reads are not bound to the submitter
and public feeds can carry task identifiers. A task ID is therefore not a secret.
This changes security and authorization behavior, so it needs an ADR.

## Requirements

1. Visitors can submit a bounded task.
2. Visitors can read their own result.
3. Historical task content is not exposed.
4. Provider consumption is bounded.
5. There is a simple emergency shutoff.

## Proposed decision

One setting, public demonstration mode, **off by default**. Off means today's
behavior. On means the following, in the existing Orchestrator, with no new
service, datastore, dependency or account system.

### Anonymous browser grant

One short-lived grant per browser covers every task that browser creates.

- **Binding.** The cookie `__Host-tal_demo` holds a random 256-bit token made by
  the server, with `Secure`, `HttpOnly`, `SameSite=Strict`, `Path=/` and no
  `Domain`. It contains no identity and no task list.
- **Server state.** One in-process map: task ID to token digest, token issue time and
  task expiry. The issue time is set when the server issues the token and is copied
  unchanged to every later task under it.
- **Establishment.** An admitted `POST /api/tasks` reuses the request's token only if
  an entry for it records an issue time less than one grant lifetime ago. Otherwise
  it issues a new one. A value the server does not recognize is never adopted.
- **Association.** The task ID is recorded against the digest, and the cookie is
  set, before the response is sent. This includes the 503 for a task recorded as
  capability-unavailable.
- **Verification.** A read is allowed only if the path's task ID, exactly as received
  and before any trimming, has an unexpired entry matching the cookie's digest
  (constant-time comparison). This happens **before any Redis access**, so a refused
  read cannot trigger mutation-on-read. Every failure is the same 404.
- **Expiry.** Each task is readable for one grant lifetime from its admission. Reads
  and later submissions extend nothing, so no token is useful for longer than twice
  that lifetime. When a token is replaced, the browser loses access to tasks under
  the old one; the console follows only the latest task. Expired entries are removed
  at each admission.
- **Caching.** `POST /api/tasks`, task reads (refusals included), `/api/events` and
  `/api/agents` send `Cache-Control: no-store`.
- **Restart.** The map is lost, so all earlier access ends. This is intended for
  the first release.
- **Limits of the design.** A copied cookie works until its tasks expire.
  Submissions in flight at once from one browser can each be issued a new token, on a
  first submission or while a token is being replaced. The browser keeps only one
  cookie, so it loses access to the tasks under the others: with two submissions, one
  task. One Orchestrator process is required; more would need shared state.
- **History.** Earlier tasks have no entry. No route adds an existing task ID, so
  no data migration is needed.

### Public read surface

**Invariant:** in demonstration mode, no unauthenticated route reveals another
visitor's task identifiers, content, results or task-specific metadata. Coarse
agent availability and configuration are public.

This is every route the v0.6.5 application registers. The route definitions are
unchanged on `main` at `0040e79`.

| Route | Today | In demonstration mode |
|---|---|---|
| `POST /api/tasks` | Open | Admission control; responses concern only the caller's submission |
| `GET /api/tasks/{id}/result`, `routing`, `telemetry`, `children`, `collaboration` | Open by task ID | Grant required |
| `GET /api/events` | Open, task-linked | Only entries whose `task_id` has an unexpired grant matching the caller's cookie. All others are omitted, including entries with no `task_id`. `limit` is applied as today, before this filter |
| `GET /api/agents` | Open; records can keep task fields from earlier tasks | The same allowlisted response for **every** caller, grant or not (below) |
| `GET /api/candidates` | Open, agent metadata | 404. The console does not call it |
| `GET /`, `/health`, `/favicon.ico`, `/static/*` | Open, static or constant | Unchanged |
| `GET`, `HEAD` on `/openapi.json`, `/docs`, `/docs/oauth2-redirect`, `/redoc` | Open, API description | Unchanged: no runtime data |
| `trace`, `trace/v2`, `execution-story/v1`, `continuation-context`, `input` reads | Bearer authentication | Unchanged |
| Runtime `POST` routes (claim, acknowledge, artifacts, delegations, completion, recovery) | Bearer authentication | Unchanged, and closed at the public ingress |

#### Agent status

An agent's status record is updated in place and fields are not cleared, so it can
hold values from an earlier task, possibly another visitor's. In demonstration
mode each entry of `/api/agents` is therefore **built from this allowlist**, never
by removing fields from the record:

| Field | Content |
|---|---|
| `agent_id`, `agent_type`, `capabilities` | Registration values |
| `providers` | Only the registered `research_executor`, `inference_provider` and `analysis_engine` names |
| `state` | `idle`, `working`, `error` or `unknown`; `fallback` is reported as `working` |

Everything else is excluded, including task and assignment IDs, free-text detail,
telemetry, fallback information and event timestamps. There is no exception for
the caller's own task: the console takes its task status from the protected reads
and the caller's own events. Agent cards no longer show a task ID or detail.

- **Polling** uses the protected reads and the two public feeds.
- **Alternate reads:** `routing` can fall back to the event stream, so it is gated
  like the rest. The grant check is on the route handler, not a path prefix, so
  encoded paths reach it too.
- **Errors:** refusals precede service and storage checks. Existing 404 bodies
  echo only the requested ID. Validation errors are already sanitized.
- **Child tasks** get no grant. Their direct reads and events are hidden. The
  parent's `collaboration` view still shows their contribution.
- **Reads can record expiry.** In v0.6.5 a `result` or `collaboration` read can
  record a claim or execution expiry, and a timed-out child can resume its parent. A
  refused read records nothing. Expiry of a task that no visitor can read, such as a
  child task or one whose grant is gone, may therefore be delayed until something
  else evaluates it, such as a late claim or an authenticated evaluation. Expiry and
  recovery are not changed by this ADR.

Gaps that remain:

- another visitor can infer that work is happening from agent state;
- the live timeline shows only the caller's own tasks, without child-agent events,
  and its "processing" line can lag when other events crowd out the caller's own;
- a test must enumerate the registered routes and fail on any route that has no
  classification, so this table cannot silently go stale.

### Bounded consumption

A submission passes these checks in order. Only step 4 changes state.

1. Content type is `application/json`, else 415. The pinned framework already does
   not parse other or missing types as JSON by default; the demonstration does not
   rely on that default.
2. The body is at most 32 KiB, else 413. This is counted as the body arrives, with or
   without `Content-Length`, before it is buffered.
3. The body holds a prompt of at most 2,000 characters that is not blank.
   `capability` may be absent or `null`, as the console omits it; any other value or
   field is refused with 422.
4. One global in-process token bucket is checked and debited with no `await`
   between. A denial is a 429 with a readable message and creates no task.

- A debit is not refunded, including for a task recorded as rejected.
- The bucket **starts empty**, so the first submission after a restart waits one
  refill interval.
- Over any period, admissions are at most the refill for that period plus the burst.
- Eligibility is judged from what an agent last reported: it must be idle, with a
  heartbeat no older than the staleness threshold (30 seconds by default). A
  submission with no eligible agent is recorded as rejected and answered with 503.
- Tasks can therefore queue for an agent that has taken work but not yet reported
  busy, or that has stopped but whose heartbeat is not yet stale. Admissions in those
  windows are still limited by the bucket, so no separate concurrency limit is added.

**Verified in the v0.6.5 source**, per execution of one admitted task, with *n*
configured inference providers:

| Path | Search | Generation attempts |
|---|---|---|
| Submission and routing | 0 | 0 |
| General task | 0 | at most *n* |
| Research, completed locally | 1 | at most *n* |
| Research, one delegated child | 1 | at most *n*, on resumption only |
| Research, delegation wave | 1 | 0 (deterministic aggregation) |

- Fallback tries each configured provider once. The inference adapters have no
  retry loop.
- The platform accepts only analysis delegation, one level, one wave and at most
  four children. The analysis agent calls no provider.
- Each generation phase also sends non-generating health requests: at most two or
  one per provider, depending on the adapter.
- The MCP search executor lists tools once and calls the search tool once. The
  locked direct search client has no retry loop.
- No routing advisor is wired, so routing calls no model. Demonstration mode
  refuses to start if one is.

**Assumptions, not verified:**

- the MCP transport library and the providers add no billable retries;
- a timed-out attempt may still be billed by the provider;
- the deployment keeps the repository's output limit (1,024 tokens per attempt by
  default) and its provider and delegation settings;
- the input size of retrieved evidence has no verified bound;
- an executed turn runs again only through explicit recovery, which multiplies the
  row above;
- holders of runtime credentials behave as the shipped agents do.

**Prerequisite to public opening:** the maintainer confirms, for every configured
generation and search provider, that a real hard spending or usage cap is in
force, and records the evidence privately. An alert is not a cap. Without that
confirmation the demonstration does not open.

### Shutoff and rollback

- **Shutoff:** task creation can be stopped outside the application, without a release or
  restart, and granted reads keep working. If provider calls must stop at once, the agents are
  also stopped; queued tasks stay queued and run when the agents restart.
- **Opening:** the mode is verified on the deployed application before any public access is
  admitted. Task reads and the two feeds are admitted and checked through the public path before
  task creation. An earlier task must not be readable, the event feed must be empty without a
  grant, agent status must show only allowlisted fields and responses must not be cached.
  Preflight and runtime routes stay closed. Opening needs a separate human authorization.
- **Deployment invariant:** before any production application deployment, replacement,
  downgrade or configuration change affecting demonstration mode, public access to task
  creation, task-linked reads, `/api/events` and `/api/agents` is closed. It stays closed until
  the deployed application is verified in demonstration mode and the public-access acceptance
  checks pass. Reopening needs a separate human authorization.
- **Rollback:** public access to task creation, the five task reads, `/api/events` and
  `/api/agents` is closed, and confirmed closed, **before** the mode is turned off or a release
  without this protection is restored. It stays closed while the mode is off.
- **Repository tooling:** the pre-production recovery tooling submits with a capability and
  reads tasks without a grant. Run it only with the mode off.

Detailed procedures are maintained privately.

Trace-reader and runtime authorization, task lifecycle and Redis keys do not
change. A visitor cookie satisfies none of those authorizations. The maintainer
uses the same visitor flow and keeps host and authenticated trace access.

## Why not something simpler or larger

| Option | Verdict |
|---|---|
| Edge rules only | Cannot bind a result to its submitter or filter feeds |
| Task ID as the secret | IDs are published and logged |
| Cookie per task | Accumulates cookies; one browser grant is simpler |
| Signed cookie listing tasks | Grows with use and loses entries under concurrent submissions |
| Grants or counters in Redis | Survive restarts, but need ACL and replay-recovery changes (ADR 0008, ADR 0009) |
| Edge gate service or accounts | New components that the requirements do not call for |

## Must fix before reopening

Each increment is reviewed and merged separately.

1. **Private reads.** The setting, the browser grant, protected reads, filtered
   feeds and the route-inventory test.
2. **Admission.** Prompt-only body, token bucket, readable denial, and a console
   line saying that prompts go to third-party providers, so visitors should not
   enter personal data.
3. **Acceptance.** On a non-production stack. Production opening is a separate
   authorization, after the provider caps are confirmed.

Tests use the real application, real Redis with the production ACL and fake
providers:

- one browser creates two tasks and reads both; another browser, no cookie, an
  unknown token, an expired entry and a padded task ID all get 404 and change
  nothing in Redis;
- a first-time visitor whose task is rejected gets the cookie and reads its routing;
- tasks recorded before the mode was on, and before a restart, cannot be read;
- every registered route is classified, and the event feed returns no entry to a
  caller without an unexpired grant for its task, including entries with no task ID;
- **stale agent records:** after one visitor's task completes with telemetry and a
  fallback, and the same agent then reports new state, `/api/agents` returns only
  allowlisted fields and values to another visitor, to a caller with no cookie and
  to the submitter. No earlier task ID, telemetry, fallback or detail appears;
- concurrent submissions never exceed the bucket, a denial creates nothing, and a
  restarted process admits nothing before the first refill;
- wrong or missing content type, an oversized chunked body, a blank prompt and a
  non-null capability are refused without a debit; `capability: null` is accepted;
- a cross-origin preflight gets no CORS permission;
- a token older than the grant lifetime is replaced even while a later task under it
  is still readable, no read extends an entry, and expired entries are removed;
- protected responses carry `no-store`, and a configured routing advisor stops
  startup;
- provider calls per task match the table above for each delegation mode;
- with the mode off, behavior is unchanged.

## Later hardening

Not required to reopen:

- per-visitor rate limit or bot challenge;
- durable grants and counters, and an unfinished-task limit;
- origin checks;
- filtering a wider event window before applying `limit`;
- a size bound on retrieved search evidence;
- disabling the API description routes;
- retention and deletion of anonymous task records;
- separate provider credentials for the public demonstration;
- an operator read role.

## Accepted limits and open decisions

Accepting this ADR accepts that:

- one visitor or script can use up the allowance and deny others until it refills;
- a restart ends visitors' access to earlier results and pauses new submissions
  for one refill interval;
- agent activity is visible in coarse form;
- a visitor is rejected while the needed agent is busy or its heartbeat is stale,
  and that attempt still spends a token; just after an agent stops, a task can still
  be accepted and wait;
- after a restart or a replaced token, an open page can keep showing an earlier task
  as pending;
- expiry of a task that no visitor can read may be recorded late;
- anonymous task records are kept indefinitely for now.

The maintainer still decides the refill rate, burst and grant lifetime. An empty
start is proposed on the expectation that the refill interval is minutes, not hours.
