# H2 Administrative Hardening Record (`home-core-dev`)

- **Recorded**: 2026-12-19
- **Scope**: sanitized record for the pre-production host only. It makes no claim about production.
  It authorizes nothing.
- **Basis**: results reported and accepted by the maintainer (Tom). They were not independently
  verified for this record, and describe the host as last reported, not necessarily as it is now.
- **Omitted on purpose**: key fingerprints, host identifiers, private paths, archive digests and
  credential details. The maintainer holds them privately.

## Disposition

H2 administrative hardening is **accepted**. The privileged recovery helper (Stage 5) is
**deferred and was not installed**. H2 recovery functionality is therefore **not complete**.

| Stage | Content | State |
| :-- | :-- | :-- |
| 0 | Full OCI boot-volume backup taken and serial console connectivity established | Accepted |
| 1 | `tom` console password login and `sudo` verified | Accepted |
| 2 | Dedicated, passphrase-protected daily SSH key | Accepted |
| 3 | `tom` and `ubuntu` removed from `lxd` | Accepted |
| 4 | General `sudo` removed from `ubuntu` | Accepted |
| 5 | Installation of the privileged same-candidate recovery helper | **Deferred, not performed** |
| 6 | Passwordless `sudo` removed from `tom`; `sudo` now requires interactive authentication | Accepted |

## Administrative access after hardening

- `tom` is the human administrator, using a dedicated daily SSH key and a separate emergency
  (recovery) key. Both passed isolated SSH login tests and `sudo` tests that required the password.
  The emergency private key is backed up and the backup copy was fingerprint-checked.
- `ubuntu` has no SSH key and no `sudo`.
- Unattended agents and automation must not assume root access. Privileged operations are run
  interactively by the maintainer. No general passwordless `sudo` exception is authorized, and the
  password is never requested, captured, transmitted or automated.
- The Oracle serial console, with `tom` password login, is the route that does not depend on SSH.

## Legacy SSH key retirement

The maintainer formally accepted retirement of the legacy shared key.

- It was removed from the `tom`, `opc`, `root` and `ubuntu` accounts.
- Independent SSH refusal tests passed for `opc`, `root` and `ubuntu`. No separate refusal result
  for `tom` is recorded here.
- A protected retirement archive is retained on the host. Three archived key files matched their
  SHA-256 manifest.
- The archive and the legacy private key have not been deleted. Deleting either needs a separate
  decision.

## Recovery-helper deferral

Without the helper there is no automated or passwordless same-candidate recovery. Recovery is a
manual, human-run action over SSH or the serial console.

The [recovery tooling design](../candidate-preprod-recovery-increment-5.md) assumes `ubuntu` as its
SSH transport identity. Installing the helper later would therefore need, each separately
authorized: a new transport key for `ubuntu`, the narrow `NOPASSWD` rule for the one helper
executable, host validation of that rule, and per-candidate authorization records. The rule is a
passwordless exception, even though a narrow one. The installation and privilege-hardening order
planned in that design was not followed: hardening went ahead without the helper.

## Backup, rebuild and restore risks

- The Stage 0 boot-volume backup was taken **before** Stages 1 to 4 and 6 and before the key
  retirement. Restoring it should be assumed to restore the earlier privileges and the legacy key.
- A rebuild or clone may run cloud-init again, or re-apply launch metadata, and restore default
  `sudo` rules, group memberships and SSH keys.
- A fresh post-hardening boot-volume backup is **recommended**. It needs separate authorization and
  is not recorded as taken.

### Required checks after any rebuild, clone or restore

Complete these before the host is trusted or ingress is restored to it:

- [ ] `sudo` rules for `tom`, `ubuntu`, `opc` and `root`, including every `NOPASSWD` entry.
- [ ] Membership of `sudo`, `lxd` and `docker`.
- [ ] Every `authorized_keys` file, compared with the privately held expected fingerprints. The
      legacy key must be absent.
- [ ] Effective SSH server settings.
- [ ] Legacy key refused, daily and emergency keys accepted.
- [ ] `tom` `sudo` requires a password.
- [ ] Serial console login works.

## Remaining follow-ups

None of these is complete, and none is authorized by this record.

| Item | State |
| :-- | :-- |
| Recovery helper installation (Stage 5) | Deferred |
| Post-hardening boot-volume backup | Recommended, not authorized |
| `docker` group membership (root-equivalent) for `tom` and `ubuntu` | Not stated in the accepted evidence; verify |
| `sudo` posture of `opc` | Not stated in the accepted evidence; verify |
| Checkpoint 4B | Not performed, not authorized |
| Compatible rollback drill | No evidence; rollback remains classified unsafe |

## Relationship to Increment 5

[Increment 5 was accepted and closed](adr-0016-m3-closure-record.md) with H2 deferred. This later
hardening does not change that closure, its evidence, or the migration authority.
