# Execution Story ES-3: proposed status update for issue #321

This is proposed text only. It does not change GitHub issue #321, which needs a separate authorization from
the maintainer. It describes repository state on the ES-3 working branch, which is unreviewed, uncommitted and
unmerged, so nothing below is a delivery or acceptance claim.

- Baseline: `origin/main` `f469c051b989d57ed907ae74ab68da5805fa02fb` (ES-2, PR #327).
- Governing record: [ADR 0017](../adr/0017-execution-story-minimal-governed-operator-projection.md), Addendum 1.

## Proposed replacement for the "Gates" list

- [x] ES-0: ADR acceptance (documentation only), PR #322
- [x] ES-1: golden bytes (PR #323), inert v2 contract (PR #324), explanation engine (PR #325)
- [x] ES-2: structural assembler seam (PR #327), in-memory evidence only
- [ ] ES-3: operator delivery. Repository implementation exists on a working branch and is awaiting review. Not
      merged. No real credential minted. Local disposable Redis/ACL exercise passed; nothing deployed.

## Proposed replacement for "Open decisions"

D2, D3, D4, D6 and D7 and the telemetry position are recorded in ADR 0017 Addendum 1, pending the maintainer's
formal acceptance of that text. D5 gates nothing and stays open.

## Proposed replacement for "Not yet evidenced"

Evidenced by hermetic tests on the working branch (in-memory authoritative store through the production
assemblers and `create_app`, no network listener):

- trace-v1 golden bytes and reader-call order are unchanged with the new routes registered;
- both new routes: 401 and 403 with zero reads, router 404 for other version paths, 409 for a final-reread
  change, one generic 500 otherwise, one assembly per request in the pinned read order, readers only;
- the optional `TRACE_READER_PRINCIPAL_JSON` fails closed at startup and leaves the four-principal default;
- the unmodified ADR-0016 generator, recovery controller and privileged helper validate an environment that
  carries the optional key.

Evidenced locally by an opt-in test (`tests/test_issue_321_es3_live_redis_http.py`, three consecutive runs):
the real `uvicorn orchestrator.presentation.api:app` entry point with `Settings.from_env`, Redis 7.4.12 with
the real ACL template and synthetic credentials, real HTTP. Observed: no Redis writes, no `agent.events`
access and no ACL denials from the new routes, zero Redis traffic for refused requests, and trace-v1 bytes
identical to the ES-2 baseline on the same data.

Not evidenced, and not claimed:

- a live 409 or 503 (hermetic tests only);
- any deployed behavior on agents-dev, any real provider run, and writer cutover on any environment;
- the mint utility against a real pepper (it ran only with a synthetic pepper in a temporary directory).

## Follow-ups outside ES-3 (not started)

- Permanent fifth-principal support in the ADR-0016 recovery tooling and helper (a helper change alters the
  reviewed helper digest and needs a maintainer-run reinstall). Separate ADR-0016 issue.
- #326 N-01 and N-02, #281 and #282, unchanged.
- Telemetry attachment to the story, if wanted, needs its own gate.
