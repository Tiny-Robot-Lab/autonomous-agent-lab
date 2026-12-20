# Trace-v1 golden bytes (ES-1A)

Baseline evidence for [ADR 0017](../../../docs/adr/0017-execution-story-minimal-governed-operator-projection.md)
sections 7 and 11 and tracking issue #321. These files pin what trace-v1
returns today so that ES-1B (v2 types) and ES-2 (assembler seam) can show they
did not change it.

Generated once from unmodified `origin/main` at `140448e` (code identical to the
ADR baseline tree `84852cb`). The tests in
`tests/test_issue_321_trace_v1_golden_bytes.py` compare bytes against them.

## What is pinned

Per history, two files:

- `<name>.canonical.json`: `TraceRootProjection.to_json()` as UTF-8
  (`canonical_json_dumps`: sorted keys, compact separators, no ASCII escaping).
- `<name>.http.json`: the body bytes of `GET /api/tasks/{root_task_id}/trace`.
  The route returns `to_dict()` through FastAPI, so key order is `to_dict`
  insertion order, not sorted. It is a different byte stream from the canonical
  one, so both are pinned.

Each file is the pinned bytes plus one trailing `\n`, which the loader removes.

Histories (all identifiers and timestamps are synthetic and fixed): pending,
working-claimed, completed, failed and unicode-id roots; completed roots with
telemetry `complete`, `partial` (window truncated) and `aged_out`; a v1 single
delegation; a WAIT_ALL wave with three children resolved `SATISFIED`; a PARTIAL
2-of-3 wave resolved `SATISFIED` by two completed children with one
`ended / barrier_resolved` residual child and a `resumable` parent; a WAIT_ALL wave
resolved `TIMED_OUT` with a residual child; a cancelled wave; unresolved and
resolved recovery with a `not_retained` turn identity.

Note that v1 output for the PARTIAL history contains no policy, fraction,
resolution or lifecycle status, so it is not visibly different from the WAIT_ALL
wave histories apart from child membership. That is the v1 behavior being pinned.

Pinned: field presence and omission (absent optional keys stay absent, there are
no nulls), key order, `version: 1`, status strings, list order, UTF-8 without
escaping, compact separators.

## Not pinned

- Redis behavior. Histories use the in-memory authoritative store, so this is
  serialization and assembler-output evidence, not Redis evidence.
- Error responses (401, 403, 404, 400, 500, 503) and headers other than
  `content-type`; these are covered by the Increment 4 endpoint tests.
- Telemetry stream parsing from real events. Observations are injected.
- PARTIAL variants other than 2-of-3 `SATISFIED` (for example `UNSATISFIABLE`, or
  other fractions). The PARTIAL history is seeded by reissuing a WAIT_ALL wave
  under PARTIAL, following an existing assembler test; it passes the real
  assembler's validation.
- Histories the existing helpers cannot seed without relaxing a guard.
- Any v2 behavior. v2 does not exist yet.

## How later work uses them

- ES-1B must keep every `*.json` here unchanged and the byte tests passing.
- ES-2 (assembler seam) must re-run them after the change, and its two ADR
  section 5a adverse fixtures (disagreeing accepted/resolved waves; a
  `SATISFIED` wave with a `waiting_for_children` parent) must be added as
  further v1 byte fixtures captured from the baseline before the seam exists.
- A failing byte test means v1 output changed. Fix the change, not the fixture.
  Do not regenerate these files for v2 work. Change them only through a
  deliberate, reviewed decision that v1 behavior is changing.
- Test helpers are imported from other test modules. A change to those helpers
  that alters seeded records will also fail these tests; that is intended.
