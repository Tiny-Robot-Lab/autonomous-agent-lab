# Execution Story ES-0 review record

Records the review evidence for [ADR 0017](../adr/0017-execution-story-minimal-governed-operator-projection.md).
It is a record, not a decision: the ADR governs.

- Baseline: tree `84852cb3327cd830ded5cfa38592bf9ef04e3d55` (merge commit `806e37477959d029b4ff993e89ace73ac7be99d5`).
- Source: the accepted ES-0 draft, moved here verbatim from the maintainer's accepted copy, 2026-12-20. Part labels
  are kept so existing references (for example "Part E") still resolve. Part A is ADR 0017 itself and Part D is its
  "Human decisions" section.
- Review record: Muse XHigh returned **APPROVE WITH NON-BLOCKING FINDINGS on rev 3**, textually closing X-02, X-03,
  N-A, N-B and N-C. M-1 and M-2 were corrected afterwards in rev 4. Muse has not reviewed rev 4 or the accepted
  copy. Review results are recorded from the maintainer's statements; the author has not seen the reports.
- "Draft disposition" below describes the state at acceptance. "Addressed" means the ADR text contains a response,
  not that behavior is implemented or verified.
- Tracking issue: https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/321

---

## Part B: Findings disposition

No finding is closed. "Addressed" means the draft contains a proposed response awaiting review.

| ID | Finding | Draft disposition |
|---|---|---|
| F-01 | trace-v1 lacks lifecycle, barrier, resolution, cancellation | Addressed: §3, §4, §5 |
| F-02 | mixing public and operator responses | Addressed: §2 items 1 and 4 |
| F-03 | source audit prerequisite | Partly: claim-relevant paths read; sufficiency is the maintainer's call |
| F-04 | per-claim provenance | Addressed: §8 |
| F-05 | isolated operator authentication | Open: decision D3 |
| F-06 | no second independent reader | Constraint kept: §2 item 1; needs review |
| F-07 | closed causal template taxonomy | Partly: categories and exclusions set; template list is ES-1 |
| F-08 | separation from #281/#282 | Addressed: §10 |
| F-09 | unresolved recovery, `not_retained` identities | Partly: v1 behavior retained; tests listed |
| F-10 | depth and wave scope disclosure | Addressed: `projection_scope` |
| N-01 | public reads can materialize expiry | Separate track; open |
| N-02 | inconsistent public response | Separate track; open |
| N-03 | structural complete is not task completion | Addressed: §4a |
| N-04 | `evaluate-expiry` accepts a caller-supplied `now` | Separate track; open |
| N-05 | reread mismatch is reported as corruption | Open: wording is D6; §6 |
| O-1 | child-completion barrier script rejects `dispatch_failed` | Separate; open; reachability unverified |

**O-1 (new, unverified reachability):** the child-completion barrier script treats a `dispatch_failed` child status as
`CORRUPT_CHILD_STATE` (`R:4543-4561`), while the resolved-wave contract permits it (`W:74-80`). Not part of
this ADR; the v2 vocabulary admits the value either way.

## Part C: Muse findings

"Closed (rev N)" is Muse's result on that revision, as reported by the maintainer. A textual closure says the
ADR wording is adequate. It says nothing about implemented behavior.

| ID | Severity | Finding | Where | Review state | Implementation evidence | Gate |
|---|---|---|---|---|---|---|
| X-01 | Major | resolution-to-parent matrix | §4 | Closed (rev 2); check scoping reworded by N-A | none yet | ES-2 |
| X-02 | Major | discriminated threshold schema | §5 | Textually closed (rev 3) | none yet | ES-1, ES-2 |
| X-03 | Minor | v1 preservation and v2 selector | §7, §5a | Textually closed (rev 3); selector is D2 | NEEDS EVIDENCE: golden bytes, adverse tests | ES-1, ES-2 |
| X-04 | Minor | three kinds of completion | §4a | Closed (rev 2) | none yet | ES-1 |
| X-05 | Minor | field governance | §7a | Closed (rev 2) | none yet | ES-1 |
| X-06 | Minor | lifecycle status scope | §3 | Closed (rev 2) | none yet | ES-1, ES-2 |
| X-07 | Minor | decisions mapped to gates | §11 | Closed (rev 2) | not applicable | all |
| X-08 | Informational | persisted status uncertainty | §6 | Closed (rev 2) | none yet | ES-1 |
| X-09 | Informational | separate reliability work and writer cutover | §10 | Closed (rev 2) | cutover unverified | ES-3 |
| N-A | Major | keep new checks out of the v1 path | §4, §5, §5a, §11 | Textually closed (rev 3) | NEEDS EVIDENCE: adverse tests | ES-2 |
| N-B | Minor | fraction wording and residual citation | §3, §5 | Textually closed (rev 3) | none yet | ES-1 |
| N-C | Minor | golden fixtures are prospective | §7, §11, Part E | Textually closed (rev 3) | NEEDS EVIDENCE: golden bytes | ES-1 |

N-A, N-B and N-C are Muse's labels and are distinct from Sonnet's numbered N-01..N-05.

## Part E: Review closure and remaining evidence

| Review step | Result |
|---|---|
| Muse XHigh on rev 3 | APPROVE WITH NON-BLOCKING FINDINGS |
| M-1 (section references for F-02, F-06) | Closed in rev 4 |
| M-2 (qualify the `/result` part of N-01) | Closed in rev 4 |
| Human ES-0 acceptance | **Given: Tom Halsan, 2026-12-20**, including D1 |

| # | Check | State |
|---|---|---|
| 1 | N-A: no v2 check is specified for the shared v1 path; no fresh read | Textually closed (rev 3) |
| 2 | N-A: the snapshot seam in §5a can be built without changing v1 reads, checks or output | NEEDS EVIDENCE |
| 3 | N-A: both adverse fixtures behave as §5a states | NEEDS EVIDENCE |
| 4 | N-B: fraction wording matches `W:183-208`; residual citation is `W:70-73` | Textually closed (rev 3) |
| 5 | N-C: v1 golden byte fixtures exist and byte identity is verified | NEEDS EVIDENCE |
| 6 | Threshold shapes, status scope, four transitions and resumable/resumed/completed unchanged from rev 2 | Under the rev 3 verdict; no per-item result reported |
| 7 | F-01..F-10, N-01..N-05 and O-1 listed, none closed without support | Under the rev 3 verdict; no per-item result reported |
