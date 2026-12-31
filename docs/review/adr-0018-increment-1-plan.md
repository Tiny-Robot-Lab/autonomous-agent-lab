# ADR 0018, Increment 1 plan: private reads

Status: approved and implemented in [PR #353](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/pull/353) (not merged, not deployed).
Baseline: `main` at `0040e79`.

This is the plan as approved, not a record of results. Implementation results are in the pull
request.

## Scope

In: the mode setting, the anonymous browser grant, protected task reads, filtered feeds,
`/api/candidates` returning 404, `no-store` at the response layer (R3-1), and the
route-inventory test.

Out (Increment 2): token bucket, content type and body limits, prompt-only body, advisor
refusal, console notice. Out (Increment 3): non-production acceptance. Until those are done
the mode must not be enabled on any public deployment, because it has no admission control.

With the mode off, behavior does not change.

## Planned changes

| File (under `services/orchestrator/src/orchestrator/` unless noted) | Change |
|---|---|
| `config.py` | `Settings.from_env` (line 223 on `main`) reads `PUBLIC_DEMO_MODE` and `PUBLIC_DEMO_GRANT_LIFETIME_SECONDS` |
| `presentation/public_demo.py` (new) | Grant store with an injected clock, cookie handling, agent projection, event filter. Kept out of `api.py`, which is already about 1,600 lines |
| `presentation/api.py` | Wire the above: one read guard on the five task reads; cookie on `POST /api/tasks` success **and** on the recorded-rejection 503; projected agents and events; candidates 404; a response middleware, active only in the mode, that sets `no-store` on every `/api/` response |
| `compose.yaml` | Pass both variables through to the orchestrator |
| `.env.example` | Document both, mode off |

No change to the domain, application use cases, Redis keys, ACL or dependencies. No console
change is required: it uses same-origin requests, so the cookie is sent automatically.

### Configuration

| `PUBLIC_DEMO_MODE` | Result |
|---|---|
| unset, empty, `false` | off |
| `true` | on; lifetime must be a positive whole number of seconds, else startup fails |
| anything else, including padded values | startup fails |

The lifetime has no default, because its value is the maintainer's decision.

### Grant store

One map: task ID to (token digest, token issue time, task expiry).

- Reuse the cookie's token only if an entry with its digest has an issue time younger than
  one lifetime; otherwise issue a new one. Never adopt an unknown value.
- A reused token copies its issue time unchanged.
- Prune expired entries at each admission. Reads extend nothing.
- The read guard compares the raw path task ID, before any trimming, and runs before the
  handler touches storage. Every refusal is one identical 404 with `no-store`.

### Feeds

- `/api/events`: fetch with today's `limit`, then keep only entries whose `task_id` has an
  unexpired grant matching the cookie.
- `/api/agents`: **build** each entry from `agent_id`, `agent_type`, `capabilities`, the three
  named `providers` keys and `state`. `fallback` becomes `working`. A missing or unrecognized
  state becomes `unknown`.

## Planned order of work (tests first)

1. Configuration parsing: unset, empty, padded, malformed, valid.
2. Grant store with a fake clock: reuse, replacement while a later task is still readable,
   expiry, pruning, unknown token.
3. Guarded reads: two tasks in one browser; another browser, no cookie, unknown token,
   expired entry and padded ID get the same 404, call no storage method and change nothing
   in Redis; tasks from before the mode or a restart are unreadable.
4. Rejected task: a first-time visitor receives the cookie on the 503 and reads its routing.
   Success, refusal 404, validation 422 and rejection 503 responses all carry `no-store`.
5. Feeds: no entry to a caller without a grant; stale agent record shows only allowlisted
   fields to the submitter, another visitor and no cookie.
6. Route inventory: enumerate `app.routes` with the mode on; every route and method must be
   in exactly one class (protected, filtered, projected, disabled, public static, runtime
   authenticated). An unclassified route fails the test.
7. Mode off: existing tests pass unchanged.

Steps 3 to 5 use the real application and real Redis with the production ACL
(`scripts/redis_test_support.py`), with an HTTPS test base URL so the `Secure` cookie is sent.

## Planned verification

```bash
.venv/bin/python -m pytest
```

Then `ruff check`, `git diff --check`, and a whitespace check of new files. A report will
state what ran, what was skipped and the diff size.

## Risks and open points

- **R3 findings** (see the [acceptance record](adr-0018-acceptance-record.md)): this
  increment takes the `no-store` part of R3-1. The ASGI guard and R3-2 belong to
  Increment 2; R3-3 and R3-4 are pre-opening gates.
- **Unhandled 500s** are produced outside application middleware, so the `no-store` test
  must say whether they are covered; if not, that gap is reported.
- **Lost grants at restart** are accepted by the ADR; an open page keeps showing "pending".
- **Console wording:** with the projection, agent cards read "Last reported detail: Not
  reported", though the detail is withheld rather than absent. Proposed fix in Increment 2.
- **Browser behavior over plain HTTP:** the `__Host-` cookie may not be accepted on a
  non-HTTPS non-production stack. Check before planning Increment 3.
- **Release tooling:** the pre-production recovery tooling works only with the mode off, as
  the ADR says.

## Stop points

Implementation, commit, push and the pull request were each approved separately. Merge,
deployment and production opening still need separate maintainer approval.
