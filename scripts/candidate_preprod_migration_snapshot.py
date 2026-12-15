"""ADR-0016 Increment 5 M1 WP2: reading a Redis snapshot of the running old stack.

Standard library only, and it judges nothing: the parsers report what a server
log and an RDB header say, and the script reports what a loaded copy holds.

The script runs inside a one-shot container of the Redis image that has the
source volume mounted read-only at ``/src``, a tmpfs at ``/data`` and no
network. It copies the snapshot, loads that copy into a private Redis reached by
a unix socket only, and prints one JSON object. The running old Redis is never
connected to. ``appendonly no`` is essential: with it on, Redis ignores the RDB.
"""

from __future__ import annotations

import re
import struct
from datetime import UTC, datetime

from scripts.candidate_preprod_migration_guards import MigrationGuardError

HEADER_BYTES = 256
SCRATCH_PATH = "/data"
SCRATCH_OPTIONS = "rw,noexec,nosuid,nodev,size=256m"

_LOG_LINE = re.compile(r"\d+:[A-Z] (\d{2} \w{3} \d{4} \d{2}:\d{2}:\d{2}\.\d{3}) [.\-*#] (.*)\Z")
_STARTED = "Background saving started by pid "
_SUCCEEDED = "Background saving terminated with success"
_FAILED = "Background saving error"

# Read-only commands against the private copy. KEYS is used only here, never
# against a live store. An unreadable record is counted, never skipped.
_RECORDS_LUA = """
local function decode(key)
  local ok, value = pcall(cjson.decode, redis.call('GET', key))
  if ok and type(value) == 'table' then return value end
end
local claims, working, statuses, counts = {}, {}, {}, {}
local unreadable_claims, unreadable_statuses = 0, 0
for _, key in ipairs(redis.call('KEYS', 'task.status:*')) do
  local task, value = string.sub(key, 13), decode(key)
  local status = value and value['status']
  if type(status) == 'string' then
    statuses[task] = status
    counts[status] = (counts[status] or 0) + 1
    if status == 'working' then working[task] = true end
  else
    unreadable_statuses = unreadable_statuses + 1
  end
end
for _, key in ipairs(redis.call('KEYS', 'task.claim:*')) do
  local task, value = string.sub(key, 12), decode(key)
  if value and value['task_id'] == task then
    claims[task] = statuses[task] or ''
  else
    unreadable_claims = unreadable_claims + 1
  end
end
return cjson.encode({dbsize = redis.call('DBSIZE'), claims = claims, working = working,
  status_counts = counts, unreadable_claims = unreadable_claims, unreadable_statuses = unreadable_statuses})
"""

# Fed to ``sh -s`` on stdin, so every command that could read stdin is redirected.
_SCRIPT = """set -eu
cp "/src/$1" /data/dump.rdb </dev/null
sum=$(sha256sum /data/dump.rdb </dev/null)
size=$(stat -c %s /data/dump.rdb </dev/null)
header=$(head -c @HEADER_BYTES@ /data/dump.rdb | base64 | tr -d '\\n')
redis-server --appendonly no --save '' --dir /data --dbfilename dump.rdb --port 0 \\
  --unixsocket /data/redis.sock --logfile /data/redis.log </dev/null >/dev/null 2>&1 &
tries=0
until [ "$(redis-cli -s /data/redis.sock ping </dev/null 2>/dev/null)" = PONG ]; do
  tries=$((tries + 1))
  [ "$tries" -le 30 ] || exit 3
  sleep 1
done
grep -q 'DB loaded from disk' /data/redis.log || exit 4
records=$(redis-cli -s /data/redis.sock --raw EVAL "$2" 0 </dev/null)
printf '{"sha256":"%s","bytes":%s,"header":"%s","records":%s}\\n' "${sum%% *}" "$size" "$header" "$records"
""".replace("@HEADER_BYTES@", str(HEADER_BYTES))


def inspection_invocation(snapshot_name: str) -> tuple[list[str], bytes]:
    """Arguments and stdin for ``sh`` in the inspection container."""
    return ["-s", "--", snapshot_name, _RECORDS_LUA], _SCRIPT.encode("ascii")


def completed_saves(log: str) -> list[datetime]:
    """Start times of the background saves that the log shows finishing successfully."""
    done: list[datetime] = []
    started: datetime | None = None
    for line in log.splitlines():
        match = _LOG_LINE.match(line)
        if not match:
            continue
        stamp, text = match.groups()
        if text.startswith(_STARTED):
            try:
                started = datetime.strptime(stamp, "%d %b %Y %H:%M:%S.%f").replace(tzinfo=UTC)
            except ValueError:
                started = None
        elif text == _SUCCEEDED and started is not None:
            done.append(started)
            started = None
        elif text.startswith(_FAILED):
            started = None
    return done


def rdb_created_at(header: bytes) -> int:
    """The ``ctime`` auxiliary field, in epoch seconds, from the start of an RDB file."""
    position = 9
    refusal = MigrationGuardError("snapshot header has no readable creation time")

    def take(count: int) -> bytes:
        nonlocal position
        chunk = header[position : position + count]
        if len(chunk) != count:
            raise refusal
        position += count
        return chunk

    def string() -> bytes:
        first = take(1)[0]
        if first < 0x40:
            return take(first)
        if first in (0xC0, 0xC1, 0xC2):
            width = 1 << (first - 0xC0)
            return str(struct.unpack({1: "<b", 2: "<h", 4: "<i"}[width], take(width))[0]).encode()
        raise refusal

    if header[:5] != b"REDIS":
        raise refusal
    while take(1) == b"\xfa":
        key, value = string(), string()
        if key == b"ctime":
            if not value.isdigit():
                raise refusal
            return int(value)
    raise refusal
