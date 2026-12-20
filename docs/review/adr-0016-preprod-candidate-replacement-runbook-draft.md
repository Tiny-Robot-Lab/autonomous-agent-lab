# Pre-Production Candidate Replacement Runbook (Draft)

- **Status**: G0 accepted as a governed procedure. Not authorized for live execution. G1-G7 require separate human authorization. The document remains a draft for one first replacement and must be revised before reuse (section 13).
- **Environment**: `home-core-dev` only (`linux/arm64`), external endpoint `agents-dev.tinyrobotlab.com`
- **Governing ADR**: [ADR-0016](../adr/0016-build-once-multi-platform-artifact-promotion-and-human-governed-deployment.md)
- **Shape**: manual, forward-only, human-governed experiment. No new controller, lock state or increment.
- **Authority**: this document authorizes nothing. Each gate in section 2 is a separate human decision.

## Purpose

Use this procedure for meaningful interim integration tests on real `linux/arm64` infrastructure,
not only before a release: when application image inputs have changed and only the real runtime
can show whether the change works. Do not publish or deploy a candidate merely to exercise the
process.

It replaces application images only. **If Compose, Redis, ACL, secret or support contracts change,
STOP and request a separate architecture decision.**

## 0. Rules that apply to every step

1. **Forward-only.** No automatic or improvised rollback. On any failure or unexpected output, stop (section 12).
2. **Never recreate, restart or stop Redis.** Never run `docker compose down`, `docker compose restart`, `--force-recreate`, `--remove-orphans`, or any `up` that omits `--no-deps` and explicit service names.
3. **Keep the currently active bundle directory.** The running Redis container bind-mounts its support scripts and ACL template from it. Moving or deleting it breaks Redis at its next restart or host reboot. It stays until Redis is recreated under separate authorization.
4. **Do not run migration or recovery tooling**, and do not write to the migration authority directory.
5. **The historical project's containers, network and Redis volume are retired.** Do not recreate them. The protected migration evidence stays.
6. **Never print configuration or secrets.** No plain `docker compose config`, no unformatted `docker inspect`, no `cat` of `.env` or secret files.
7. **Production is excluded** (section 14).
8. **Never run a command that still contains a placeholder.** Replace every `<NAME>` token with its recorded value first, and reread the line before running it. If a value is not known, stop. Every placeholder in a command is inside quotes; keep the quotes. Host paths and IDs may contain only `A-Z a-z 0-9 . _ / -`, paths are absolute (`~` does not expand inside quotes) with no trailing slash, and commit IDs are the full 40 characters.
9. **Empty output is a failure.** An inspection, query or filter that prints nothing where a value is expected is a stop, even if it exits `0`. Two empty captures are never "identical".
10. **Privileged host commands are run by Tom, interactively.** `sudo` asks for Tom's password in a real terminal (connect with `ssh -t`). Never use `sudo -S`, an askpass helper, a credential keep-alive loop or a `NOPASSWD` rule, and never put the password in a file, variable or command. Agents do not run host commands. A failed or cancelled authentication is a stop.
11. **If the host does not support a required command, option or output format, including `up --dry-run`, `config --format json` or `docker pull --platform`, STOP.** Do not substitute another command without separate human review.

Values shown in angle brackets are private or per-run. Record them in the private operator notes, not in the repository.

| Placeholder | Meaning |
| :-- | :-- |
| `<OLD_DIR>` | Active bundle directory on the host |
| `<NEW_DIR>` | New directory, a sibling of `<OLD_DIR>` named by the new `candidate_id` |
| `<ENV_FILE>` | Protected deployment `.env` |
| `<AUTHORITY_DIR>` | Migration authority directory |
| `<TRANSFER_DIR>` | Private temporary directory on the host holding the transferred new bundle |
| `<HOST>` | Private SSH address of the host |
| `<DAILY_KEY>` | Workstation path of Tom's daily SSH private key (never read or copy its contents) |
| `<OLD_ID>`, `<NEW_ID>` | Current and new `candidate_id` |
| `<NEW_MANIFEST_SHA256>` | New canonical `manifest_sha256` presented for G2 |
| `<OLD_SUMS_SHA256>`, `<NEW_SUMS_SHA256>` | File hash of each bundle's `SHA256SUMS`, recorded in section 3 |
| `<LOCK_SHA256>` | Migration lock file hash recorded in section 1 |
| `<HIST_PROJECT>`, `<HIST_NETWORK>`, `<HIST_VOLUME>` | Retired Compose project, network and volume names, copied exactly from the protected migration evidence |
| `<NEW_SOURCE_COMMIT>` | Source commit in the new manifest |
| `<NEW_CARRIER_COMMIT>` | Commit on `release-candidates` that added the new bundle |
| `<MAINTENANCE_PROCEDURE>` | Private maintenance activation and lift procedure (section 8) |
| `<PROBE_TASK_ID>` | Previously completed task used as the state-continuity probe |
| `<TASK_ID>` | ID returned by a smoke task submission |
| `<EVIDENCE_DIR>` | Private evidence directory outside the repository |

All blocks run in `bash`, on the workstation and on the host (start `bash` first). Functions and variables last only for that shell session: redefine them after a reconnect.

Define `eq` in **both** shells. It compares two values exactly, fails on an empty value and prints only the label:

```bash
eq() {  # usage: eq ACTUAL EXPECTED LABEL
  if [ -n "$1" ] && [ "$1" = "$2" ]; then echo "OK: $3"; else echo "STOP: $3" >&2; return 1; fi
}
```

On the host, commands run under the human administrative identity. Define these as well. `dc` ensures that no shell variable can override the environment file. `need` turns a failed, empty or whitespace-only result into a visible stop:

```bash
dc() {  # usage: dc BUNDLE_DIR COMPOSE_ARGS...
  local dir=$1; shift
  sudo env -i PATH=/usr/bin:/bin HOME=/root docker compose \
    --project-name autonomous-agent-lab --project-directory "$dir" \
    --env-file "<ENV_FILE>" -f "$dir/compose.release.yaml" "$@"
}
APPS="orchestrator worker research-agent research-agent-2 analysis-agent"
AGENTS="worker research-agent research-agent-2 analysis-agent"
need() {  # usage: need COMMAND ARGS...
  local out
  out=$("$@") && [[ $out =~ [^[:space:]] ]] || { echo "STOP: empty or failed: $*" >&2; return 1; }
  printf '%s\n' "$out"
}
retired_check() (  # read-only; prints RETIRED or STOP
  set -o pipefail
  stop() { echo "STOP: retired-resource check: $*" >&2; exit 1; }
  hist="<HIST_PROJECT>"
  [ -n "$hist" ] && [ "$hist" != autonomous-agent-lab ] || stop "historical project name"
  [[ $hist != *[\<\>]* ]] || stop "unresolved historical project placeholder"
  hist_net="<HIST_NETWORK>"
  [ -n "$hist_net" ] && [[ $hist_net != *[\<\>]* ]] || stop "historical network name"
  hist_vol="<HIST_VOLUME>"
  [ -n "$hist_vol" ] && [[ $hist_vol != *[\<\>]* ]] || stop "historical volume name"
  # positive controls: the same queries must see the current project
  live=$(sudo docker ps -aq --filter label=com.docker.compose.project=autonomous-agent-lab) || stop query
  [ "$(printf '%s\n' "$live" | grep -c .)" -eq 6 ] || stop "current project does not show six containers"
  nets=$(sudo docker network ls --format '{{.Name}}') || stop query
  vols=$(sudo docker volume ls -q) || stop query
  grep -Fxq autonomous-agent-lab_agent_net <<<"$nets" || stop "current network not listed"
  grep -Fxq autonomous-agent-lab_redis_data <<<"$vols" || stop "current volume not listed"
  # nothing historical may exist, by label or by exact name
  for q in "ps -aq" "network ls -q" "volume ls -q"; do
    found=$(sudo docker $q --filter "label=com.docker.compose.project=$hist") || stop query
    [ -z "$found" ] || stop "resource with historical label ($q)"
  done
  grep -Fxq "$hist_net" <<<"$nets" && stop "historical network exists"
  grep -Fxq "$hist_vol" <<<"$vols" && stop "historical volume exists"
  echo RETIRED
)
```

## 1. Preconditions and candidate identities

### Current candidate

| Field | Value |
| :-- | :-- |
| `candidate_id` | `20261209-3e916a199306-r48243252383` |
| `manifest_sha256` (canonical) | `6d0ae1be6166f8f690390b7b9ae4df712aa7cb774d456bda57530caf277ee66b` |
| Source commit | `3e916a199306b710d085a282a31b1c9e28e56095` |
| Carrier commit | `efffd00893d62e55921e3c88c819a304ee95c7a4` |

`manifest_sha256` is computed over the canonical encoding. It is **not** the file hash listed for `candidate-manifest.json` in `SHA256SUMS`.

### New candidate (fill in before G2)

`candidate_id`, `manifest_sha256`, source commit, carrier commit, workflow run and `SHA256SUMS` file hash. G2 binds these exact values.

### All of these must be true

- [ ] The new candidate is already published on `release-candidates` under separate authorization.
- [ ] Its source commit is on `main` and descends from the current candidate's source commit. An older candidate is a rollback and is out of scope.
- [ ] Application image inputs genuinely changed (section 5), for a feature or fix that is meant to be tested. A rebuild that only yields different digests does not qualify.
- [ ] At least one application index digest differs from the current candidate.
- [ ] Migration authority reads `EXTERNAL_RESTORATION_VERIFIED`, revision `17`, `interrupted_from` null.
- [ ] No recovery or migration session is active.
- [ ] All six containers of project `autonomous-agent-lab` are running, Redis and orchestrator healthy.
- [ ] The historical project's resources remain retired (`retired_check` prints `RETIRED`).
- [ ] `<OLD_DIR>` verifies against its own `SHA256SUMS` (check below).
- [ ] Tom can log in with the daily key and run `sudo` with a password, and serial console access is available if SSH fails.
- [ ] `<ENV_FILE>` supplies `TINY_AGENT_LAB_REDIS_SECRET_ROOT` (check below prints `PRESENT`).
- [ ] The maintenance control (section 8) is available to the operator.
- [ ] One named operator runs the change. Nothing else is deploying to the host.
- [ ] At least one previously completed task ID is recorded as the state-continuity probe, with its result saved.

Check that the variable is assigned exactly once with a non-empty value. This prints only `PRESENT` or `STOP`, never the value:

```bash
K='^[[:space:]]*(export[[:space:]]+)?TINY_AGENT_LAB_REDIS_SECRET_ROOT[[:space:]]*='
V="[[:space:]]*[\"']?[^\"'[:space:]#]"
[ "$(sudo grep -Ec "$K" "<ENV_FILE>")" = 1 ] &&
  [ "$(sudo grep -Ec "$K$V" "<ENV_FILE>")" = 1 ] && echo PRESENT || echo STOP
```

Confirm the historical resources are still retired:

```bash
retired_check
```

Verify the active bundle on the host:

```bash
sudo sh -c 'cd "<OLD_DIR>" && sha256sum -c --quiet SHA256SUMS' && echo "OK: old bundle files" || echo STOP
eq "$(sudo sha256sum "<OLD_DIR>/SHA256SUMS" | awk '{print $1}')" "<OLD_SUMS_SHA256>" "old SHA256SUMS"
```

(`<OLD_SUMS_SHA256>` comes from section 3, so run this block after it.)

Check the authority without changing it, and record the lock hash as `<LOCK_SHA256>`:

```bash
sudo jq -e --arg id "<OLD_ID>" --arg m "6d0ae1be6166f8f690390b7b9ae4df712aa7cb774d456bda57530caf277ee66b" \
  '.state == "EXTERNAL_RESTORATION_VERIFIED" and .revision == 17 and .interrupted_from == null
   and .candidate_id == $id and .manifest_sha256 == $m' \
  "<AUTHORITY_DIR>/migration-lock.json" >/dev/null && echo "OK: authority" || echo STOP
need sudo sha256sum "<AUTHORITY_DIR>/migration-lock.json"
```

## 2. Human authorization gates

Each gate is an explicit, recorded decision by Tom. None implies the next.

| Gate | Authorizes | Evidence required first |
| :-- | :-- | :-- |
| G0 | Accepting this runbook | Review of the draft |
| G1 | Publishing a new candidate | Named `main` commit |
| G2 | Selecting `<NEW_ID>` for pre-production | Sections 3 and 5 complete |
| G3 | Staging files and pulling images on the host | G2 |
| G4 | Activating maintenance | Sections 4, 6 and 7 pre-checks complete |
| G5 | Replacing the application containers. **Forward-only from here.** | External denial proven, baseline captured |
| G6 | Lifting maintenance | Section 10 passed |
| G7 | Accepting or rejecting the deployment | Sections 11 and 13 complete |

At G5, Tom also states whether the operator may stop the five **new** application containers as containment after a failure. Without that statement, ask first.

## 3. Candidate Bundle validation (operator workstation)

From a clean checkout of `main`, with `eq` defined:

```bash
git fetch origin main release-candidates
WORK=$(mktemp -d)
git archive "<NEW_CARRIER_COMMIT>" "candidates/<NEW_ID>" | tar -x -C "$WORK"
B="$WORK/candidates/<NEW_ID>"
git archive efffd00893d62e55921e3c88c819a304ee95c7a4 "candidates/<OLD_ID>" | tar -x -C "$WORK"
OLD_B="$WORK/candidates/<OLD_ID>"

# identity, bound to the G2 values
eq "$(.venv/bin/python scripts/candidate_bundle.py verify-bundle "$B")" \
   "$(printf 'candidate_id: %s\nmanifest_sha256: %s\nbundle: valid' "<NEW_ID>" "<NEW_MANIFEST_SHA256>")" "new candidate identity"
eq "$(.venv/bin/python scripts/candidate_bundle.py verify-bundle "$OLD_B")" \
   "$(printf 'candidate_id: %s\nmanifest_sha256: %s\nbundle: valid' "<OLD_ID>" "6d0ae1be6166f8f690390b7b9ae4df712aa7cb774d456bda57530caf277ee66b")" "old candidate identity"
eq "$(jq -er .source.commit "$B/candidate-manifest.json")" "<NEW_SOURCE_COMMIT>" "new source commit"
eq "$(git log --format=%H origin/release-candidates -- "candidates/<NEW_ID>")" "<NEW_CARRIER_COMMIT>" "single carrier commit"

.venv/bin/python scripts/candidate_bundle.py validate-compose "$B/compose.release.yaml" \
  --manifest "$B/candidate-manifest.json" --bundle-root "$B" && echo "OK: compose" || echo STOP
(cd "$B" && shasum -a 256 -c SHA256SUMS) && echo "OK: new files" || echo STOP
(cd "$OLD_B" && shasum -a 256 -c SHA256SUMS) && echo "OK: old files" || echo STOP
shasum -a 256 "$OLD_B/SHA256SUMS" "$B/SHA256SUMS"   # record as <OLD_SUMS_SHA256> and <NEW_SUMS_SHA256>

git merge-base --is-ancestor 3e916a199306b710d085a282a31b1c9e28e56095 "<NEW_SOURCE_COMMIT>" && echo "OK: descends" || echo STOP
git merge-base --is-ancestor "<NEW_SOURCE_COMMIT>" origin/main && echo "OK: on main" || echo STOP
git merge-base --is-ancestor "<NEW_CARRIER_COMMIT>" origin/release-candidates && echo "OK: carrier" || echo STOP
```

Required: every check prints `OK` and no `STOP` line appears.

## 4. Immutable image digest verification

The expected values come only from the new `candidate-manifest.json`, never from tags.

### 4.1 Index children (workstation)

For the four application images and Redis, the registry's `linux/arm64` child must equal the manifest value:

```bash
for c in orchestrator worker research_agent analysis_agent redis; do
  if [ "$c" = redis ]; then f=".redis"; else f=".images.$c"; fi
  ref=$(jq -er "$f | .repository + \"@\" + .index_digest" "$B/candidate-manifest.json") || { echo "STOP: $c"; break; }
  want=$(jq -er "$f.linux_arm64_digest" "$B/candidate-manifest.json") || { echo "STOP: $c"; break; }
  got=$(docker buildx imagetools inspect --raw "$ref" |
    jq -r '.manifests[] | select(.platform.os=="linux" and .platform.architecture=="arm64") | .digest')
  eq "$got" "$want" "arm64 child $c" || break
done
```

Required: five `OK` lines.

### 4.2 Pulled images (host, after G3 and staging)

No registry login. The references are read from the staged manifest:

```bash
for c in orchestrator worker research_agent analysis_agent; do
  m="<NEW_DIR>/candidate-manifest.json"
  repo=$(sudo jq -er ".images.$c.repository" "$m") &&
    index=$(sudo jq -er ".images.$c.index_digest" "$m") &&
    child=$(sudo jq -er ".images.$c.linux_arm64_digest" "$m") &&
    sudo docker pull --platform linux/arm64 "$repo@$index" &&
    sudo docker pull --platform linux/arm64 "$repo@$child" &&
    ids=$(sudo docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' "$repo@$index" "$repo@$child") &&
    [ "$(printf '%s\n' "$ids" | grep -Ec '^sha256:[0-9a-f]{64} linux/arm64$')" -eq 2 ] &&
    [ "$(printf '%s\n' "$ids" | sort -u | wc -l)" -eq 1 ] &&
    echo "OK: $c $(printf '%s\n' "$ids" | head -1)" || { echo "STOP: $c"; break; }
done
```

Required: four `OK` lines. Record the image IDs. If the index and child IDs differ (for example because of a different Docker image store), stop for review rather than relaxing the check.

## 5. Redis, ACL and secret-contract compatibility

This experiment replaces application images only. Compare old and new bundles on the workstation:

```bash
diff <(grep -v '^ *image:' "$OLD_B/compose.release.yaml") <(grep -v '^ *image:' "$B/compose.release.yaml") &&
  echo "OK: compose differs in image lines only" || echo STOP
diff -r "$OLD_B/runtime-support" "$B/runtime-support" && echo "OK: runtime-support" || echo STOP
q='{redis, secret_contract_version: .rollback.secret_contract_version}'
eq "$(jq -S "$q" "$B/candidate-manifest.json")" "$(jq -S "$q" "$OLD_B/candidate-manifest.json")" "redis and secret contract"
git diff --quiet 3e916a199306b710d085a282a31b1c9e28e56095 "<NEW_SOURCE_COMMIT>" -- scripts/container compose.yaml infrastructure/redis &&
  echo "OK: contracts unchanged" || echo STOP
git diff 3e916a199306b710d085a282a31b1c9e28e56095 "<NEW_SOURCE_COMMIT>" -- services packages   # for human review
```

Then list the changed application image inputs, which are the paths the Dockerfiles copy and the
Dockerfiles themselves:

```bash
changed=$(git diff --name-only 3e916a199306b710d085a282a31b1c9e28e56095 "<NEW_SOURCE_COMMIT>" -- \
  'packages/contracts/src' 'packages/infrastructure/src' 'packages/policy/src' \
  'services/*/src/*' 'services/*/requirements.lock' 'services/*/Dockerfile' \
  'scripts/container') && [ -n "$changed" ] && printf '%s\n' "$changed" || echo "STOP: no image input change"
```

This list must not be empty. If a Dockerfile starts copying another path, add it here first.

Required:

- [ ] The only compose differences are application `image:` lines.
- [ ] `runtime-support/` is byte-identical.
- [ ] The Redis block and secret contract version (currently `1`) are identical.
- [ ] `scripts/container` is unchanged. It holds the secret entrypoint copied into the images, so a change is a secret and startup contract change.
- [ ] A written, human-reviewed statement says the new code reads existing Redis state without migration.

Any change to the Compose, Redis, ACL, secret or support contracts means this runbook does not apply. **Stop and request a separate architecture decision.**

The new manifest will still say `redis_state_rollback_safe: false`. Tom accepts at G2 that no rollback is claimed.

## 6. Protected, non-overwriting staging (after G3)

Copy the eight bundle files from the workstation as `tom`, using the daily key, into a new private temporary directory. The files are named one by one, so nothing else is sent:

```bash
TO="tom@<HOST>"
ssh -o IdentitiesOnly=yes -i "<DAILY_KEY>" "$TO" 'umask 077 && mkdir "<TRANSFER_DIR>" "<TRANSFER_DIR>/runtime-support"' &&
  scp -o IdentitiesOnly=yes -i "<DAILY_KEY>" "$B/SHA256SUMS" "$B/candidate-manifest.json" "$B/compose.release.yaml" \
    "$TO:<TRANSFER_DIR>/" &&
  scp -o IdentitiesOnly=yes -i "<DAILY_KEY>" \
    "$B/runtime-support/redis-acl-entrypoint.sh" "$B/runtime-support/redis-healthcheck.sh" \
    "$B/runtime-support/redis-mountinfo.sh" "$B/runtime-support/users.acl.template" \
    "$TO:<TRANSFER_DIR>/runtime-support/" &&
  echo TRANSFERRED || echo STOP
```

`mkdir` fails if the directory exists, and then nothing is copied.

Then stage on the host with the block below. **Never use `chmod -R` or `chown -R`, and never fix a mismatch by hand.** The block:

- requires `<OLD_DIR>` and the transfer directory to hold exactly the expected entries: regular files with one link and directories, no symlinks;
- refuses an existing `<NEW_DIR>`, one that is not a sibling of `<OLD_DIR>`, extended attributes (including ACLs) on `<OLD_DIR>`, and group- or world-writable reference modes;
- creates `<NEW_DIR>` closed (`0700`), then gives each new path the owner, group and mode of its `<OLD_DIR>` counterpart;
- never changes anything in `<OLD_DIR>`, and verifies owner, group, mode and content before printing `STAGED`.

```bash
sudo /usr/bin/python3 -I - "<OLD_DIR>" "<NEW_DIR>" "<TRANSFER_DIR>" "<NEW_ID>" <<'PY'
import json, os, stat, sys

old, new, src, new_id = sys.argv[1:5]
SUPPORT = ("redis-acl-entrypoint.sh", "redis-healthcheck.sh", "redis-mountinfo.sh", "users.acl.template")
FILES = ["SHA256SUMS", "candidate-manifest.json", "compose.release.yaml"]
FILES += ["runtime-support/" + name for name in SUPPORT]
EXPECTED = dict.fromkeys(FILES, "file")
EXPECTED["runtime-support"] = "dir"


def stop(message):
    sys.exit("STOP: " + message)


def inventory(root):
    if not stat.S_ISDIR(os.lstat(root).st_mode):
        stop("not a directory: " + root)
    found, pending = {}, [""]
    while pending:
        parent = pending.pop()
        with os.scandir(os.path.join(root, parent)) as entries:
            for entry in entries:
                rel = os.path.join(parent, entry.name)
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    found[rel] = "dir"
                    pending.append(rel)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    found[rel] = "file"
                else:
                    found[rel] = "unsafe"
    if found != EXPECTED:
        odd = sorted(set(found.items()) ^ set(EXPECTED.items()))
        stop("unexpected or missing entries in %s: %s" % (root, odd))


def metadata(root):
    result = {}
    for rel in ["", *EXPECTED]:
        path = os.path.join(root, rel) if rel else root
        info = os.lstat(path)
        xattrs = os.listxattr(path, follow_symlinks=False) if hasattr(os, "listxattr") else []
        if xattrs:
            stop("extended attributes or ACL on " + path)
        result[rel] = (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode))
    return result


def read(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
        return handle.read()


for path in (old, new, src):
    if not os.path.isabs(path) or os.path.realpath(path) != path:
        stop("path is not absolute and canonical: " + path)
if old == new or os.path.dirname(old) != os.path.dirname(new) or os.path.basename(new) != new_id:
    stop("new directory must be a sibling of the old one, named by the new candidate_id")
if os.path.lexists(new):
    stop("new directory already exists")
inventory(old)
inventory(src)
if json.loads(read(os.path.join(src, "candidate-manifest.json")))["candidate_id"] != new_id:
    stop("transferred manifest names another candidate")
reference = metadata(old)
if any(mode & 0o022 for _, _, mode in reference.values()):
    stop("old directory has group- or world-writable entries")

os.umask(0o077)
os.mkdir(new, 0o700)
os.mkdir(os.path.join(new, "runtime-support"), 0o700)
for rel in FILES:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(os.path.join(new, rel), flags, 0o600), "wb") as handle:
        handle.write(read(os.path.join(src, rel)))
for rel in [*FILES, "runtime-support", ""]:  # the top directory is opened up last
    path = os.path.join(new, rel) if rel else new
    uid, gid, mode = reference[rel]
    os.chown(path, uid, gid, follow_symlinks=False)
    os.chmod(path, mode)

inventory(new)
if metadata(new) != reference:
    stop("owner, group or mode parity failed")
if metadata(old) != reference:
    stop("old directory changed during staging")
if any(read(os.path.join(new, rel)) != read(os.path.join(src, rel)) for rel in FILES):
    stop("content differs from the transfer")
print("STAGED: %d paths match the old directory" % len(reference))
PY
```

Required: the `STAGED` line. Any other outcome is a stop. A partly created `<NEW_DIR>` is left in place for review; do not delete it or rerun over it. Then:

```bash
sudo sh -c 'cd "<NEW_DIR>" && sha256sum -c --quiet SHA256SUMS' && echo "OK: new bundle files" || echo STOP
eq "$(sudo sha256sum "<NEW_DIR>/SHA256SUMS" | awk '{print $1}')" "<NEW_SUMS_SHA256>" "new SHA256SUMS"
dc "<NEW_DIR>" config --quiet && echo "OK: config" || echo STOP
want=$(sudo jq -er '(.images[], .redis) | .repository + "@" + .index_digest' "<NEW_DIR>/candidate-manifest.json" | LC_ALL=C sort -u)
eq "$(dc "<NEW_DIR>" config --images | LC_ALL=C sort -u)" "$want" "resolved image references"
```

Do not overwrite, edit or repoint anything in `<OLD_DIR>`. Then pull and verify images (section 4.2).

## 7. Preserve Redis and authoritative state

Define the state capture and the runtime binding check:

```bash
redis_facts() (
  set -o pipefail
  R=autonomous-agent-lab-redis-1
  need sudo docker inspect --format '{{.Id}} {{.Image}} {{.State.StartedAt}} {{.RestartCount}}' "$R" &&
    need sudo docker inspect --format '{{range .Mounts}}{{.Type}} {{.Source}} {{.Destination}}{{println}}{{end}}' "$R" | LC_ALL=C sort &&
    need sudo docker volume inspect --format '{{.Name}} {{.CreatedAt}} {{.Mountpoint}}' autonomous-agent-lab_redis_data &&
    sudo docker exec "$R" /bin/sh /usr/local/bin/redis-healthcheck.sh >/dev/null &&
    echo healthy
)
check_runtime() (  # project, network and published ports of all six containers
  set -o pipefail
  for s in redis $APPS; do
    n="autonomous-agent-lab-$s-1"
    eq "$(sudo docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$n")" autonomous-agent-lab "$s project" || exit 1
    eq "$(sudo docker inspect --format '{{json .NetworkSettings.Networks}}' "$n" | jq -r 'keys | join(",")')" autonomous-agent-lab_agent_net "$s network" || exit 1
    want='{}'
    [ "$s" = orchestrator ] && want='{"8080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}'
    eq "$(sudo docker inspect --format '{{json .NetworkSettings.Ports}}' "$n" | jq -cS 'with_entries(select(.value != null))')" "$want" "$s ports" || exit 1
  done
)
```

Capture before G5, keeping the files in `<EVIDENCE_DIR>`:

```bash
redis_facts > "<EVIDENCE_DIR>/redis-before.txt" && echo CAPTURED || echo STOP
check_runtime
```

After replacement, compare:

```bash
redis_facts > "<EVIDENCE_DIR>/redis-after.txt" &&
  [ -s "<EVIDENCE_DIR>/redis-before.txt" ] &&
  cmp -s "<EVIDENCE_DIR>/redis-before.txt" "<EVIDENCE_DIR>/redis-after.txt" &&
  echo "OK: redis unchanged" || echo STOP
```

Before G4, check the resolved Compose state and preview the exact change. `config --format json` contains environment values: **never run it without the `jq` filter shown.**

```bash
eq "$(dc "<NEW_DIR>" config --format json | jq -er .name)" autonomous-agent-lab "resolved project name"
eq "$(dc "<NEW_DIR>" config --services | LC_ALL=C sort | paste -sd' ' -)" \
   "analysis-agent orchestrator redis research-agent research-agent-2 worker" "resolved services"
eq "$(printf '%s\n' $APPS | LC_ALL=C sort | paste -sd' ' -)" \
   "analysis-agent orchestrator research-agent research-agent-2 worker" "five targeted services"
dc "<NEW_DIR>" config --format json | jq -e '
  ([.services | to_entries[] | select((.value.ports // []) | length > 0) | .key] == ["orchestrator"])
  and (.services.orchestrator.ports | length == 1 and .[0].host_ip == "127.0.0.1"
       and (.[0].published | tostring) == "8080" and .[0].target == 8080)' >/dev/null &&
  echo "OK: resolved loopback port" || echo STOP

plan=$(dc "<NEW_DIR>" up --dry-run --no-deps --no-build --pull never $APPS 2>&1) && printf '%s\n' "$plan" || echo STOP
eq "$(printf '%s\n' "$plan" | grep -oE 'Container [^ ]+' | awk '{print $2}' | LC_ALL=C sort -u | paste -sd' ' -)" \
   "autonomous-agent-lab-analysis-agent-1 autonomous-agent-lab-orchestrator-1 autonomous-agent-lab-research-agent-1 autonomous-agent-lab-research-agent-2-1 autonomous-agent-lab-worker-1" "dry-run scope"
printf '%s\n' "$plan" | grep -Eqi 'redis|volume|network' && echo "STOP: dry run names redis, a volume or a network" || echo "OK: no redis, volume or network"
```

Required: every line prints `OK` or `CAPTURED`, with no `STOP`. The dry-run output format has not been observed on this host, so a mismatch is a stop for review.

## 8. Cloudflare maintenance

The mechanism is host infrastructure and is not defined in this repository. Use the control accepted during the topology migration, recorded privately as `<MAINTENANCE_PROCEDURE>`. Do not improvise a different one, and do not touch the tunnel itself.

1. After G4, activate maintenance.
2. From off the host, prove that submission is denied:

   ```bash
   curl -sS -o /dev/null -w '%{http_code}\n' -X POST https://agents-dev.tinyrobotlab.com/api/tasks \
     -H 'Content-Type: application/json' -d '{"capability":"general","prompt":"maintenance denial probe"}'
   ```

   Required: the expected maintenance response, never `202`. Confirm no matching new task appears in loopback `GET /api/events`.
3. Keep maintenance active until G6. If anything is uncertain, it stays active.

Expect external monitoring alerts during the window.

## 9. Targeted application-container replacement

### 9.1 Quiesce and capture the baseline

The five targeted services were checked exactly in section 7. On the host:

```bash
curl -fsS http://127.0.0.1:8080/api/agents
curl -fsS 'http://127.0.0.1:8080/api/events?limit=25'
curl -fsS -o "<EVIDENCE_DIR>/probe-before.json" "http://127.0.0.1:8080/api/tasks/<PROBE_TASK_ID>/result" &&
  [ -s "<EVIDENCE_DIR>/probe-before.json" ] && echo CAPTURED || echo STOP
for s in $APPS; do
  id=$(dc "<OLD_DIR>" ps -q "$s")
  [ -n "$id" ] || { echo "STOP: no running container for $s"; continue; }
  need sudo docker inspect --format '{{.Name}} {{.Id}} {{.Config.Image}} {{.Image}} {{.RestartCount}}' "$id"
done
```

Required: `CAPTURED`, five container lines and no `STOP` line.

Wait until all submitted work is finished and no new task events appear for five minutes. The API has no listing of in-flight tasks, so this is an observation, not proof. Then run section 7 and request G5.

### 9.2 Replace (after G5)

`sudo -v` below is a single interactive authentication immediately before the first command, so that a password prompt is unlikely to interrupt the replacement. It is not a keep-alive: run it once, never in a loop, and do not rely on the cached credential lasting. If a prompt appears anyway, Tom answers it.

```bash
sudo -v &&
  dc "<OLD_DIR>" stop $AGENTS &&
  dc "<OLD_DIR>" stop orchestrator &&
  dc "<NEW_DIR>" up -d --no-deps --no-build --pull never orchestrator ||
  echo STOP
```

Wait up to 120 seconds for the orchestrator to report `healthy`. Only then:

```bash
dc "<NEW_DIR>" up -d --no-deps --no-build --pull never $AGENTS || echo STOP
```

From this point use `<NEW_DIR>` for application services. `<OLD_DIR>` still backs the Redis container (rule 3).

`up` recreates each application container whose configuration changed: the previous one is removed and replaced under the same name, so there is no previous container to return to. Their images and `<OLD_DIR>` remain. Never run a later `up` from `<NEW_DIR>` without `--no-deps` and explicit service names, because it could recreate Redis.

## 10. Health and functional checks (loopback, maintenance still active)

Repeat the section 9.1 inspection loop with `<NEW_DIR>` in place of `<OLD_DIR>` (five container lines, no `STOP`). Then check images, bindings, Redis and the lock exactly:

```bash
(
  for s in $APPS; do
    case $s in research-agent*) c=research_agent ;; analysis-agent) c=analysis_agent ;; *) c=$s ;; esac
    ref=$(sudo jq -er ".images.$c | .repository + \"@\" + .index_digest" "<NEW_DIR>/candidate-manifest.json") &&
      id=$(sudo docker image inspect --format '{{.Id}}' "$ref") &&
      eq "$(sudo docker inspect --format '{{.Config.Image}} {{.Image}}' "autonomous-agent-lab-$s-1")" "$ref $id" "$s image" ||
      { echo "STOP: $s"; break; }
  done
)
check_runtime
eq "$(sudo sha256sum "<AUTHORITY_DIR>/migration-lock.json" | awk '{print $1}')" "<LOCK_SHA256>" "migration lock unchanged"
curl -fsS -o "<EVIDENCE_DIR>/probe-after.json" "http://127.0.0.1:8080/api/tasks/<PROBE_TASK_ID>/result" &&
  cmp -s "<EVIDENCE_DIR>/probe-before.json" "<EVIDENCE_DIR>/probe-after.json" && echo "OK: probe unchanged" || echo STOP
```

Also run the section 7 "after" comparison.

- [ ] Five `image` checks print `OK` (both research agents use the same image).
- [ ] All five are running; restart counts stay at `0` for five minutes; orchestrator is healthy.
- [ ] `check_runtime` prints `OK` for project, network and ports of all six containers; only the orchestrator publishes a port, `8080` on loopback.
- [ ] `GET /health` returns `{"status":"ok"}`. This endpoint is static and proves little by itself.
- [ ] `GET /api/agents` shows `worker-1`, `research-agent-1`, `research-agent-2` and `analysis-agent-1` with fresh state.
- [ ] The probe task result from the baseline is unchanged.
- [ ] One `general` and one `research` task submitted on loopback are accepted (`202`) and complete successfully.
- [ ] A collaboration smoke task completes, if the source diff touches orchestration, routing, delegation, barrier, recovery or agent runtime.
- [ ] Section 7 output is identical to the pre-change capture.
- [ ] Application logs, reviewed privately, show no authentication, ACL or schema errors.

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/tasks -H 'Content-Type: application/json' \
  -d '{"capability":"general","prompt":"candidate replacement smoke"}'
curl -fsS "http://127.0.0.1:8080/api/tasks/<TASK_ID>/result"
```

Smoke tasks write state with the new code. Use only non-sensitive prompts.

If the source diff also changes Compose, Redis, entrypoint, persistence or startup behavior, ADR-0016 section 16 requires reboot validation. Such a candidate is outside this experiment.

## 11. External HTTPS and task submission (after G6)

Lift maintenance with `<MAINTENANCE_PROCEDURE>`, then from off the host:

- [ ] `https://agents-dev.tinyrobotlab.com/health` succeeds with a valid certificate.
- [ ] The console loads and shows the four agents.
- [ ] One `general` task submitted through `POST /api/tasks` returns `202` and its result completes.
- [ ] Orchestrator events on the host show that task, which confirms routing to this deployment.
- [ ] External monitoring returns to healthy.

On any failure, reactivate maintenance first, then follow section 12.

## 12. Failure handling

**STOP for human review. No automatic rollback.**

1. Stop issuing commands that change anything. Do not retry.
2. Keep maintenance active, or reactivate it.
3. Do not restart stopped application containers, run `<OLD_DIR>` `up`, manually remove containers or images, or touch Redis or the volume.
4. Stop the new application containers only if Tom allowed it at G5 or allows it now.
5. Capture evidence (section 13).
6. Record where the procedure stopped. Tom decides the next action, which may be a forward fix through a further candidate.

A lost connection during a command means an unknown outcome: inspect live state before deciding anything.

Recovery is manual and human-run, over SSH or the serial console. The privileged recovery helper is deferred and not installed ([H2 record](h2-security-hardening-record.md)). Any recovery action beyond these stop steps needs Tom's separate decision.

## 13. Evidence and retention

Keep in `<EVIDENCE_DIR>`, with UTC timestamps:

- gate decisions and the operator's name;
- old and new identities from section 1;
- sections 3 to 7 command output, before and after;
- maintenance activation, denial proof and lift times;
- container identities and image IDs before and after;
- loopback and external check results with task IDs;
- migration lock hash at start and end (must match);
- deviations, stops and the G7 decision.

Do not collect environment values, secrets, Redis keys or values, or tunnel configuration. Put only a sanitized summary in the repository.

Retain `<OLD_DIR>`, `<NEW_DIR>`, both image sets and the evidence until Tom authorizes cleanup. Never prune images or volumes as part of this procedure.

Close the run, successful or not, with the read-only checks:

```bash
retired_check
eq "$(sudo sha256sum "<AUTHORITY_DIR>/migration-lock.json" | awk '{print $1}')" "<LOCK_SHA256>" "migration lock unchanged"
```

**Before reusing this runbook**, revise it: the current-candidate values in sections 1, 3 and 5 will be out of date, and the application directory will differ from the directory backing Redis. Both directories must be kept.

**After acceptance**, record outside the migration lock that `<NEW_ID>` is now deployed. The lock stays bound to `<OLD_ID>` as a record of the migration; it does not describe the current candidate. The recovery helper is deferred; any future recovery authorization must be bound to `<NEW_ID>`, `<NEW_DIR>`, and the Redis mounts still pointing at `<OLD_DIR>`.

## 14. Production exclusion

This runbook applies to `home-core-dev` only. It creates no acceptance record, grants no production eligibility, and authorizes nothing on `home-core`, including the production lock, tunnel or routing.

## Acceptance criteria for one real replacement

1. Gates G0 to G7 are each recorded, in order.
2. The deployed application images match the new manifest's index digests and `linux/arm64` children.
3. At least one application image differs from the previous candidate.
4. Redis container ID, start time, restart count, image, mounts and volume identity are unchanged.
5. The pre-change probe task result is intact.
6. External submission was proven denied before the first container stop.
7. All checks in sections 10 and 11 pass.
8. The migration lock is byte-identical: `EXTERNAL_RESTORATION_VERIFIED`, revision `17`.
9. No rollback, mutating Redis operation, migration or recovery tooling, or production action occurred.
10. Evidence is complete and Tom records acceptance.

A run that stops safely is a valid experimental result, but it does not meet these criteria.
