# ADR-0016 M2D Evidence and M3 Closure Record

- **Recorded**: 2026-12-18
- **Scope**: sanitized record for `home-core-dev`. It authorizes nothing.
- **Terminology**: M2D was the operational reboot-survival and historical-retirement checkpoint.
  M3 is the term in the
  [topology migration contract](../candidate-preprod-topology-migration-increment-5.md), section 17.
  They were not originally defined as the same milestone. The accepted M2D evidence is applied to
  the M3 closure requirements it supports.

## Human decisions

- Tom formally accepted reboot survival.
- ADR-0016 Increment 5 is formally accepted and closed.
- The authoritative migration lock remains `EXTERNAL_RESTORATION_VERIFIED`, revision `17`.
- No additional `COMPLETED` state is required by the accepted operational disposition.

## Evidence

### Retained artifact: pre-reboot baseline (verified)

| Field | Value |
| :-- | :-- |
| Artifact | `m2d-pre-reboot-baseline-20261219.txt`, retained privately by the maintainer |
| Integrity | Exact identifiers and artifact hashes are retained in private operational evidence |

It records, before the reboot:

- `authority=PASS` and `preflight_all=PASS` (it does not state the lock state or revision);
- the boot ID before the reboot;
- all six replacement containers `running`, restart policy `unless-stopped`, restart count `0`,
  with Redis and orchestrator `healthy` and the other four reporting no healthcheck;
- all six historical containers `exited`, restart policy `no`.

Container identifiers in the file are deliberately not reproduced here.

### Post-reboot: human-reviewed operational results

These results are recorded in the engineering conversation and were relayed by the maintainer.
**No separately retained post-reboot evidence artifact has been identified**, and they were not
independently verified for this record.

- The boot ID changed: the earlier value matched the retained baseline, and the value after the
  reboot differed. Exact identifiers and artifact hashes are retained in private operational evidence.
- The six replacement containers recovered.
- The six historical containers remained stopped.
- Local and external health returned HTTP `200`.
- The migration authority remained at revision `17`.

## M3 closure requirements

| M3 requirement (contract section 17) | Disposition | Basis |
| :-- | :-- | :-- |
| Separately authorized host reboot | Supported | Changed boot ID; human acceptance |
| Old project remains stopped | Supported | Post-reboot result |
| `autonomous-agent-lab` healthy | Supported | Containers recovered; local health `200` |
| External ingress healthy | Supported | External health `200` |
| **Redis state continuous** | **Not evidenced** | No post-reboot state-continuity observation is recorded. Container recovery and `/health` do not show it: `/health` is static |
| Reboot evidence and closure recorded outside the lock | This record | Post-reboot results are not independently archived |
| Human acceptance with old resources retained stopped | Supported for containers | Reboot survival accepted. Retention of the old network and volume is not separately recorded |

## Items not dispositioned by this evidence

No completion or formal disposition was found in the repository for these. Closing Increment 5
does not show that they were performed.

| Item | Source | State |
| :-- | :-- | :-- |
| Recovery helper installation | Contract section 17 | Deferred, not performed |
| `sudo-rs` rule and privilege hardening (H2) | Contract section 17; recovery contract notes broad sudo rules pending it | Deferred, not performed |
| Checkpoint 4B | Contract section 17 | Deferred, not authorized |
| Retention window and post-4B cleanup gate for old-project resources | Contract section 18, item 7 | Open |
| Compatible rollback drill on `home-core-dev` | ADR-0016 section 23, Increment 5 | No drill evidence located. All three published candidates declare rollback unsafe |

ADR-0016's five-increment cap means none of these creates a new increment without the maintainer's
explicit approval. How each one is dispositioned is the maintainer's decision.

## Addendum (2026-12-19): later status

Apart from the removal of exact identifiers and artifact hashes before publication, the tables
above are left as recorded on 2026-12-18. The following was supplied by the maintainer
and was not independently verified for this record.

### State continuity: later live verification

A later read-only API check found that a task created before the reboot was still readable after
the host reboot and Redis restart.

This supports the **Redis state continuous** requirement for the task checked. It is a later live
observation, **not** an independently archived artifact captured immediately after the reboot, and
it does not show that all state was preserved. No such artifact is claimed.

### Later dispositions

| Item | State |
| :-- | :-- |
| `sudo-rs` / privilege hardening (H2) | Administrative hardening accepted; see the [H2 record](h2-security-hardening-record.md) |
| Recovery helper installation (H2 Stage 5) | Explicitly deferred, not performed |
| Historical Docker containers, network and Redis volume | Reported retired. Protected migration evidence is preserved |
| Retention window and post-4B cleanup gate | Resources reported retired; no separate disposition of the gate is recorded |
| Checkpoint 4B | Not performed, not authorized |
| Compatible rollback drill | No evidence. Rollback remains classified unsafe |

The migration authority remains `EXTERNAL_RESTORATION_VERIFIED`, revision `17`.
