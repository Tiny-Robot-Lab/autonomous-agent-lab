# ADR-0016 Increment 5, M1 WP2: writer-stop correction

Status: approved by Tom (2026-12-14) and implemented in the repository. The
requirement, evidence and limitations are recorded once, as PF-2 in section 8
of the [WP2 acceptance record](adr-0016-increment-5-m1-wp2-acceptance-contract-draft.md).
This implies no WP2, M1, M2A, M2B or production acceptance.

## Signal mapping

| Step (in order) | Signal | Timeout |
| --- | --- | --- |
| orchestrator | SIGTERM | 30 s |
| quiescence check | | 10 min snapshot wait |
| worker | SIGINT | 30 s |
| research-agent | SIGINT | 30 s |
| research-agent-2 | SIGINT | 30 s |
| analysis-agent | SIGINT | 30 s |

Every writer must exit 0.

## Why a snapshot

`task.claim:<task_id>` records an assignment, and only the orchestrator can
write it. A claim alone does not mean that work is executing (claim-timeout
materialization keeps it), so the task status decides. No Redis identity can
list keys or request a snapshot, so the check reads a copy of the snapshot that
Redis writes on its own schedule. `agent.state:*` is self-reported and is not
used. The earlier proposal to copy AOF files was dropped: it needed
`CONFIG SET`, which no identity has.

## Implementation

| Part | Where |
| --- | --- |
| Signals, clean-exit rule, termination records | `scripts/candidate_preprod_migration_source.py` |
| Snapshot wait, inspection, refusal record | `QuiescenceCollector` in `scripts/candidate_preprod_migration_collectors.py` |
| Log and RDB header parsing, inspection script | `scripts/candidate_preprod_migration_snapshot.py` |
| Judgment | `validate_quiescence` in `scripts/candidate_preprod_migration_guards.py` |
| Durable step before the agent stop | `accept_quiescence` in `scripts/candidate_preprod_migration_authority.py` |
| Order | `MigrationController.run_copy` |
| tmpfs option on the one-shot container | `scripts/candidate_preprod_migration_docker.py` |

## Follow-up, not part of this change

- Handle `SIGTERM` in the agent services in a later candidate.
- An advisory run of the same check before restart suppression would let an
  operator resolve leftover `working` claims while the orchestrator is still up.
