"""ADR-0016 Increment 5 M1 Increment 4: the only Docker boundary for migration.

Every call names an explicit Docker config directory and context, and the
context must resolve to a local unix socket. Containers started here are
one-shot: digest-pinned, never pulled, without network, read-only root,
capabilities dropped, named volumes only. The live configuration is audited
before start, and removal is verified afterwards.
The one exception to the run profile is the image check, whose container is
created, inspected and removed without ever being started.

Inspect output is projected by format string so that container environments
(and their secrets) are never read.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import IO, Any

from scripts import candidate_preprod_recovery as recovery
from scripts.candidate_preprod_migration_guards import MigrationGuardError

PLATFORM = "linux/arm64"
LABEL = "tinyagentlab.m1.migration"
_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}\Z")
_PINNED_RE = re.compile(r"[a-z0-9][a-z0-9._/:\-]{0,200}@sha256:[0-9a-f]{64}\Z")
_MAX_OUTPUT = 256 * 1024
_COMMAND_TIMEOUT = 60

_CONTAINER_FORMAT = (
    '{"id":{{json .Id}},"name":{{json .Name}},"image":{{json .Config.Image}},"labels":{{json .Config.Labels}},'
    '"running":{{json .State.Running}},"restarting":{{json .State.Restarting}},"paused":{{json .State.Paused}},'
    '"status":{{json .State.Status}},"exit_code":{{json .State.ExitCode}},"oom_killed":{{json .State.OOMKilled}},'
    '"finished_at":{{json .State.FinishedAt}},"restart_policy":{{json .HostConfig.RestartPolicy.Name}},'
    '"network_mode":{{json .HostConfig.NetworkMode}},"privileged":{{json .HostConfig.Privileged}},'
    '"readonly_rootfs":{{json .HostConfig.ReadonlyRootfs}},"cap_add":{{json .HostConfig.CapAdd}},'
    '"cap_drop":{{json .HostConfig.CapDrop}},"security_opt":{{json .HostConfig.SecurityOpt}},'
    '"mounts":{{json .Mounts}},'
    # Whole object: naming an omitempty field such as Tmpfs fails when it is absent.
    '"host_config":{{json .HostConfig}},"config_entrypoint":{{json .Config.Entrypoint}},'
    '"config_cmd":{{json .Config.Cmd}},"networks":{{json .NetworkSettings.Networks}},'
    '"config_user":{{json .Config.User}}}'
)
_VOLUME_FORMAT = (
    '{"name":{{json .Name}},"driver":{{json .Driver}},"scope":{{json .Scope}},"options":{{json .Options}},'
    '"labels":{{json .Labels}},"created_at":{{json .CreatedAt}}}'
)

Runner = Callable[[Sequence[str], bytes, int], tuple[int, bytes, bytes]]
Spawner = Callable[[Sequence[str], IO[bytes]], Any]


def require_name(value: Any, what: str) -> str:
    if not (isinstance(value, str) and _NAME_RE.fullmatch(value)):
        raise MigrationGuardError(f"{what} is not a valid resource name")
    return value


def require_pinned(image: Any) -> str:
    if not (isinstance(image, str) and _PINNED_RE.fullmatch(image)):
        raise MigrationGuardError("image must be pinned by sha256 digest")
    return image


def _run(argv: Sequence[str], stdin: bytes, timeout: int) -> tuple[int, bytes, bytes]:
    try:
        return recovery._run_bounded_subprocess(
            argv,
            env=recovery.build_subprocess_env(purpose="inspect"),
            stdin_bytes=stdin,
            timeout_seconds=timeout,
            max_stdout_bytes=_MAX_OUTPUT,
            max_stderr_bytes=_MAX_OUTPUT,
            what="migration docker command",
        )
    except recovery.RecoveryError as exc:
        raise MigrationGuardError("docker command failed, timed out, or exceeded its output bound") from exc


def _spawn(argv: Sequence[str], output: IO[bytes]) -> subprocess.Popen:
    return subprocess.Popen(
        list(argv),
        stdin=subprocess.DEVNULL,
        stdout=output,
        stderr=subprocess.DEVNULL,
        env=recovery.build_subprocess_env(purpose="inspect"),
    )


@dataclass(frozen=True)
class VolumeMount:
    volume: str
    destination: str
    read_only: bool

    def argument(self) -> str:
        require_name(self.volume, "volume")
        readonly = ",readonly" if self.read_only else ""
        # volume-nocopy: an image can never populate an empty volume on mount.
        return f"type=volume,src={self.volume},dst={self.destination},volume-nocopy{readonly}"


class IsolatedDocker:
    """Docker CLI calls bound to one explicit local context. Nothing is defaulted."""

    def __init__(
        self,
        *,
        binary: str,
        config_dir: str,
        context: str,
        run: Runner = _run,
        spawn: Spawner = _spawn,
    ) -> None:
        for path in (binary, config_dir):
            if not PurePosixPath(path).is_absolute():
                raise MigrationGuardError("docker binary and config directory must be absolute paths")
        self._base = (binary, "--config", config_dir, "--context", require_name(context, "docker context"))
        self._run = run
        self._spawn = spawn
        self._sequence = 0
        endpoint = self.text("context", "inspect", context, "--format", "{{.Endpoints.docker.Host}}").strip()
        if not endpoint.startswith("unix://"):
            raise MigrationGuardError("docker context is not a local unix socket")

    def text(self, *args: str, stdin: bytes = b"", timeout: int = _COMMAND_TIMEOUT) -> str:
        code, out, _ = self._run((*self._base, *args), stdin, timeout)
        if code != 0:
            raise MigrationGuardError(f"docker {args[0]} failed; the state is unknown")
        return out.decode("utf-8", "replace")

    def follow(self, output: IO[bytes], *args: str) -> Any:
        return self._spawn((*self._base, *args), output)

    def _json(self, *args: str) -> list[dict[str, Any]]:
        try:
            return [json.loads(line) for line in self.text(*args).splitlines() if line.strip()]
        except ValueError as exc:
            raise MigrationGuardError("docker inspect output is malformed") from exc

    def containers(self, *filters: str) -> list[dict[str, Any]]:
        """Inspect every container, running or not, that matches all filters."""
        flags = [item for value in filters for item in ("--filter", value)]
        ids = self.text("ps", "-a", "--no-trunc", *flags, "--format", "{{.ID}}").split()
        if not ids:
            return []
        found = self._json("inspect", "--type", "container", "--format", _CONTAINER_FORMAT, *ids)
        if len(found) != len(ids):
            raise MigrationGuardError("container listing and inspection disagree")
        return found

    def image_manifest(self, ident: str) -> Any:
        """The platform manifest Docker selected for a container.

        Read on its own because only an engine with the containerd image store
        reports it; without it this fails or returns ``None``, and is refused.
        """
        out = self.text("inspect", "--type", "container", "--format", "{{json .ImageManifestDescriptor}}", ident)
        try:
            return json.loads(out)
        except ValueError as exc:
            raise MigrationGuardError("docker inspect output is malformed") from exc

    def selected_manifest(self, *, migration_id: str, image: str) -> Any:
        """The platform manifest this engine selects for a local image.

        Creates a container that is never started, reads it, and removes it.
        No platform is requested, so the selection is the one Compose would get.
        The tmpfs keeps the image's declared volume from being created.
        """
        self._sequence += 1
        name = require_name(f"tal-m1-{migration_id}-image-check-{self._sequence}", "container")
        if self.containers(f"name=^/{name}$"):
            raise MigrationGuardError("a container with this name already exists; human review is required")
        try:
            self.text(
                "create", "--name", name, "--label", f"{LABEL}={migration_id}", "--pull", "never",
                "--network", "none", "--read-only", "--cap-drop", "ALL",
                "--security-opt", "no-new-privileges", "--restart", "no", "--tmpfs", "/data",
                require_pinned(image),
            )  # fmt: skip
            return self.image_manifest(name)
        finally:
            self._remove(name)

    def volume_names(self) -> list[str]:
        return self.text("volume", "ls", "--format", "{{.Name}}").split()

    def volume(self, name: str) -> dict[str, Any]:
        """Inspect one volume. Check this before mounting: Docker creates a missing one."""
        found = self._json("volume", "inspect", "--format", _VOLUME_FORMAT, require_name(name, "volume"))
        if len(found) != 1 or found[0]["name"] != name:
            raise MigrationGuardError("volume inspection did not return the named volume")
        return found[0]

    def run_once(
        self,
        *,
        migration_id: str,
        role: str,
        image: str,
        entrypoint: str,
        args: Sequence[str],
        mounts: Sequence[VolumeMount],
        capabilities: Sequence[str] = (),
        tmpfs: Mapping[str, str] | None = None,
        stdin: bytes = b"",
        timeout: int = _COMMAND_TIMEOUT,
    ) -> tuple[int, str]:
        """Create, audit, start once, and remove. Returns the observed exit code and stdout."""
        self._sequence += 1
        name = require_name(f"tal-m1-{migration_id}-{role}-{self._sequence}", "container")
        if self.containers(f"name=^/{name}$"):
            raise MigrationGuardError("a container with this name already exists; human review is required")
        create = [
            "create", "--name", name, "--label", f"{LABEL}={migration_id}", "--pull", "never",
            "--platform", PLATFORM, "--network", "none", "--read-only", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--restart", "no", "--entrypoint", entrypoint,
        ]  # fmt: skip
        for capability in capabilities:
            create += ["--cap-add", capability]
        for mount in mounts:
            create += ["--mount", mount.argument()]
        for path, options in (tmpfs or {}).items():
            create += ["--tmpfs", f"{path}:{options}"]
        if stdin:
            create.append("--interactive")
        create += [require_pinned(image), *args]
        try:
            self.text(*create)
            self._audit(name, image, mounts, capabilities, tmpfs or {})
            start = ["start", "--attach", *(["--interactive"] if stdin else []), name]
            _, out, _ = self._run((*self._base, *start), stdin, timeout)
            state = self._one(name)
            if state["status"] != "exited" or state["oom_killed"] is not False:
                raise MigrationGuardError(f"{role} container did not finish normally")
            return state["exit_code"], out.decode("utf-8", "replace")
        finally:
            self._remove(name)

    def _one(self, name: str) -> dict[str, Any]:
        found = self.containers(f"name=^/{name}$")
        if len(found) != 1:
            raise MigrationGuardError("expected exactly one container")
        return found[0]

    def _audit(
        self,
        name: str,
        image: str,
        mounts: Sequence[VolumeMount],
        capabilities: Sequence[str],
        tmpfs: Mapping[str, str],
    ) -> None:
        """Check the live configuration before start.

        Architecture is not audited: :data:`PLATFORM` is requested at create, but
        container inspection here reports no architecture. Isolated integration
        preflight must establish it.
        """
        live = self._one(name)
        actual = sorted((m.get("Type"), m.get("Name"), m.get("Destination"), m.get("RW")) for m in live["mounts"])
        expected = sorted(("volume", m.volume, m.destination, not m.read_only) for m in mounts)
        isolated = (
            live["image"] == image
            and live["network_mode"] == "none"
            and live["privileged"] is False
            and live["readonly_rootfs"] is True
            and live["restart_policy"] == "no"
            and live["cap_drop"] == ["ALL"]
            and sorted(c.removeprefix("CAP_") for c in live["cap_add"] or []) == sorted(capabilities)
            and any(o.startswith("no-new-privileges") for o in live["security_opt"] or [])
            and actual == expected
            and ((live.get("host_config") or {}).get("Tmpfs") or {}) == dict(tmpfs)
        )
        if not isolated:
            raise MigrationGuardError("live container configuration is not the isolated configuration")

    def _remove(self, name: str) -> None:
        """Remove only the container this object created, then prove it is gone."""
        # --volumes removes only anonymous volumes, never a named one.
        self._run((*self._base, "rm", "--force", "--volumes", name), b"", _COMMAND_TIMEOUT)
        if self.containers(f"name=^/{name}$"):
            raise MigrationGuardError("temporary container could not be removed; human cleanup is required")
