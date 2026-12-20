# M3 Closure Documentation Correction (Proposal)

- **Status**: Reviewed and applied to the target on 2026-12-18, uncommitted at that time; delivered to
  the repository with pull request #320. The diff below
  is the original proposal. Section 17 was reconciled further in the working tree afterwards, and
  those later changes are not shown in it; see the closure record.
- **Target**: [Topology migration contract](../candidate-preprod-topology-migration-increment-5.md), sections 9 and 17
- **Scope**: documentation only. No lock, code, state or ADR change.

## Finding

| Source | Says |
| :-- | :-- |
| Contract section 17, M3 | Mark the migration lock `COMPLETED` |
| Contract section 9 | Lists `REBOOT_VERIFIED` and `COMPLETED` in a *proposed* state model, subject to M1 proof |
| WP2 acceptance draft | Lists both as `LATER (M3)` |
| `MigrationState` in `scripts/candidate_preprod_migration_authority.py` | Implements neither |
| ADR-0016 | Does not name either state |

The maintainer reports that reboot verification and closure are accepted with the lock at
`EXTERNAL_RESTORATION_VERIFIED`, revision 17. Nothing found in ADR-0016 or the code requires a
further transition. The one conflicting instruction is the section 17 M3 bullet, which this
correction changes on the maintainer's decision.

The WP2 draft is left as written, as a historical acceptance record.

## Diff

```diff
--- a/docs/candidate-preprod-topology-migration-increment-5.md
+++ b/docs/candidate-preprod-topology-migration-increment-5.md
@@ -124,6 +124,7 @@
   9. `REBOOT_VERIFIED`
   10. `COMPLETED`
   11. `INTERRUPTED_HUMAN_REVIEW_REQUIRED`
+- **Implemented states**: `REBOOT_VERIFIED` and `COMPLETED` were proposed here and not implemented. The last successful lock state is `EXTERNAL_RESTORATION_VERIFIED`; M3 closure is recorded outside the lock (section 17).

 ---

@@ -351,7 +352,7 @@
 - **M2A**: Final read-only preflight on the pre-production host and explicit human go/no-go gate.
 - **M2B**: Maintenance activation and external denial verification -> stop old writers -> clean stop old Redis -> target volume creation and verified state transfer -> start target stack in order -> local validation; **stop before restoring ingress**.
 - **M2C**: Ingress restoration and Mac-side external verification; **stop before reboot**.
-- **M3**: Separately authorized host reboot verification (`old project` remains stopped, `autonomous-agent-lab` healthy, Redis state continuous, external ingress healthy) -> mark migration lock `COMPLETED` -> human acceptance of migrated topology with old resources retained stopped; **stop before helper installation**.
+- **M3**: Separately authorized host reboot verification (`old project` remains stopped, `autonomous-agent-lab` healthy, Redis state continuous, external ingress healthy) -> record the reboot evidence and closure outside the migration lock, which remains `EXTERNAL_RESTORATION_VERIFIED` -> human acceptance of migrated topology with old resources retained stopped; **stop before helper installation**.
 - **Later (Increment 5 continuation)**: Helper installation and `sudo-rs` rule/privilege-hardening migration (**H2**), followed by separate **Checkpoint 4B** reconsideration.
 - **No Increment 6** is created.

```

## Closure record

See [the M3 closure record](adr-0016-m3-closure-record.md), which separates the retained
pre-reboot evidence from the maintainer's acceptance.
