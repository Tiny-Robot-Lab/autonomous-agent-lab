"""ADR-0016 Increment 5 M1 WP2-4: the env file checks before Compose uses it.

Files are real; Docker is ``SimulatedDocker``. These tests show what is refused
before and around a Compose call. They say nothing about how Compose parses.
"""

# ruff: noqa: F811 - pytest fixtures are imported and then named as parameters
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_env as env
from scripts import candidate_preprod_migration_guards as guards
from scripts import generate_runtime_credentials as credentials
from tests.test_issue_adr0016_increment5_migration_authority import POLICY, Harness, root  # noqa: F401
from tests.test_issue_adr0016_increment5_migration_integration import (
    TARGET_VOLUME,
    SimulatedDocker,
    _env_file,
    _migrate,
    harness,  # noqa: F401
    world,  # noqa: F401
)
from tests.test_issue_adr0016_increment5_migration_recovery import (
    _interrupted,
    _reopened,
    _restore_authorization,
)

SECRET_ROOT = "/srv/synthetic/secrets"
BASE = f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={SECRET_ROOT}\n"
COMPOSE = b"secret: ${TINY_AGENT_LAB_REDIS_SECRET_ROOT:?required}/a\nmode: ${MODE:-stub}\nliteral: $$HOME\n"
CANARY = "canary-value-that-must-not-appear"


def _write(directory: Path, text: str, mode: int = 0o600) -> Path:
    path = directory / "env"
    path.write_text(text)
    os.chmod(path, mode)
    os.chown(path, -1, os.getgid())
    return path


def _verify(path: Path, **over: Any) -> None:
    arguments: dict[str, Any] = {
        "uid": os.getuid(),
        "gid": os.getgid(),
        "approved_sha256": hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else "0" * 64,
        "compose": COMPOSE,
        "secret_root": SECRET_ROOT,
        "accepted_defaults": frozenset(),
        **over,
    }
    env.verify_env_file(str(path), **arguments)


def test_the_approved_file_with_every_value_stated_is_accepted(root: Path) -> None:
    _verify(_write(root, BASE + "MODE=live\n"))
    _verify(_write(root, BASE), accepted_defaults=frozenset({"MODE"}))


@pytest.mark.parametrize("defect", ["group-readable", "symlink", "hard-link", "missing", "writable-directory"])
def test_an_untrusted_file_is_refused(root: Path, defect: str) -> None:
    directory = root / "host"
    directory.mkdir(mode=0o700)
    path = _write(directory, BASE + "MODE=live\n", 0o640 if defect == "group-readable" else 0o600)
    if defect == "symlink":
        path.rename(directory / "real")
        path.symlink_to(directory / "real")
    elif defect == "hard-link":
        os.link(path, directory / "second")
    elif defect == "missing":
        path.unlink()
    elif defect == "writable-directory":
        os.chmod(directory, 0o770)
    with pytest.raises(guards.MigrationGuardError, match="not trusted"):
        _verify(path)


def test_another_owner_or_other_bytes_are_refused(root: Path) -> None:
    path = _write(root, BASE + "MODE=live\n")
    with pytest.raises(guards.MigrationGuardError, match="not trusted"):
        _verify(path, uid=os.getuid() + 1)
    with pytest.raises(guards.MigrationGuardError, match="not the approved file"):
        _verify(path, approved_sha256=hashlib.sha256(b"another").hexdigest())


@pytest.mark.parametrize(
    ("line", "message"),
    [
        (f"MODE={CANARY}\nMODE={CANARY}", "strict parsing"),
        (f"export MODE={CANARY}", "strict parsing"),
        (f"MODE={CANARY}\n{CANARY}", "strict parsing"),
        (f"MODE={CANARY}\nRUNTIME_CREDENTIAL_PEPPER={CANARY}", "strict parsing"),
        (f"MODE=${CANARY}", "interpolated"),
        (f'MODE="{CANARY}"', "double-quoted"),
        (f"MODE='{CANARY}", "misquoted"),
        (f"MODE={CANARY} # note", "comment"),
        (f"MODE= {CANARY}", "whitespace"),
        (f"MODE=live\nCOMPOSE_PROFILES={CANARY}", "must not set COMPOSE_PROFILES"),
    ],
    ids=["duplicate", "export", "no-equals", "partial-credentials", "interpolation", "double-quote",
         "open-quote", "inline-comment", "padded", "cli-steering"],
)
def test_anything_compose_would_rewrite_is_refused_without_echoing_it(root: Path, line: str, message: str) -> None:
    path = _write(root, f"{BASE}{line}\n")
    with pytest.raises(guards.MigrationGuardError, match=message) as caught:
        _verify(path)
    assert CANARY not in str(caught.value) and caught.value.__cause__ is None


@pytest.mark.parametrize(
    ("text", "over", "message"),
    [
        (BASE, {}, "silently default MODE"),
        (BASE + "MODE=\n", {}, "silently default MODE"),
        (BASE + "MODE=''\n", {}, "silently default MODE"),
        (BASE, {"accepted_defaults": frozenset({"MODE", "MODEL"})}, "not one the Compose file has"),
        ("MODE=live\n", {}, "secret root"),
        (BASE + "MODE=live\n", {"secret_root": "/srv/other"}, "secret root"),
        (BASE + "MODE=live\n", {"compose": b"a: ${OTHER:?required}"}, "must set OTHER"),
        (BASE, {"compose": b"a: ${MODE:-${NESTED}}", "accepted_defaults": frozenset({"MODE"})}, "default NESTED"),
        (BASE + "NESTED=x\n", {"compose": b"a: ${MODE:-${NESTED:-}}"}, "silently default MODE"),
        (BASE + "MODE=live\n", {"compose": b"a: ${MODE:+x}"}, "unsupported substitution"),
        (BASE + "MODE=live\n", {"compose": b"a: ${MODE:-x"}, "unsupported substitution"),
        (BASE + "MODE=live\n", {"compose": b"a: $MODE"}, "unsupported substitution"),
        (BASE + "MODE=live\n", {"compose": b"a: ${HOME}"}, "process environment"),
    ],
    ids=["unset", "empty", "empty-quoted", "unknown-acceptance", "no-root", "other-root", "required",
         "nested-unset", "nested-hides-nothing", "plus-form", "unclosed", "unbraced", "process-name"],
)
def test_nothing_is_left_to_a_silent_default(root: Path, text: str, over: dict[str, Any], message: str) -> None:
    with pytest.raises(guards.MigrationGuardError, match=message):
        _verify(_write(root, text), **over)


def test_a_stated_value_leaves_its_nested_fallback_unused(root: Path) -> None:
    _verify(_write(root, BASE + "MODE=live\n"), compose=b"a: ${MODE:-${NESTED:-}}")


def test_the_repository_compose_and_generated_credentials_are_understood(root: Path) -> None:
    compose = (Path(__file__).parents[1] / "compose.yaml").read_bytes()
    text = BASE + "CLOUDFLARE_TUNNEL_TOKEN=synthetic\n"
    text += credentials.format_managed_block(credentials.generate_credential_data()) + "\n"
    stated = {line.partition("=")[0] for line in text.splitlines()}
    references, _ = env._references(compose.decode().replace("$$", ""))
    names = {name for name, operator in env._names(references) if operator != ":?"}
    _verify(_write(root, text), compose=compose, accepted_defaults=frozenset(names - stated))


# --- Around the Compose call ----------------------------------------------------


def _compose_calls(world: SimulatedDocker) -> int:
    return sum(command[0] == "compose" for command in world.commands)


def _old_stack_changes(world: SimulatedDocker) -> list[list[str]]:
    return [
        c
        for c in world.commands
        if c[0] in {"update", "stop", "compose"} or (c[0] == "start" and not c[-1].startswith("tal-m1-"))
    ]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda path: path.write_text(path.read_text() + "LATER=1\n"), "not the approved file"),
        (lambda path: path.unlink(), "not trusted"),
        (lambda path: os.chmod(path, 0o644), "not trusted"),
    ],
    ids=["changed", "missing", "mode"],
)
def test_an_unapproved_file_is_refused_before_the_lock(
    harness: Harness, world: SimulatedDocker, change: Callable[[Path], Any], message: str
) -> None:
    run = _migrate(harness, world)  # the authorization binds the file as it is now
    change(_env_file(world))

    with run, pytest.raises(guards.MigrationGuardError, match=message):
        run.run_copy(**run.grants)

    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())
    assert _old_stack_changes(world) == []


@pytest.mark.parametrize("when", ["before-create", "during-create", "before-start"])
def test_a_file_changed_after_the_lock_stops_the_migration(
    harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    run = _migrate(harness, world)
    path = _env_file(world)

    def change() -> None:
        _env_file(world, path.read_text() + "LATER=1\n")

    if when == "before-create":
        stop = run._actions.stop_redis
        monkeypatch.setattr(run._actions, "stop_redis", lambda: (stop(), change()))
    elif when == "during-create":
        compose = world._compose
        monkeypatch.setattr(world, "_compose", lambda *args: (change(), compose(*args))[1])

    with run, pytest.raises(guards.MigrationGuardError, match="not the approved file"):
        run.run_copy(**run.grants)
        change()
        run.start_target()

    assert _compose_calls(world) == (0 if when == "before-create" else 1)
    assert not any(c[0] == "start" and not c[-1].startswith("tal-m1-") for c in world.commands)
    assert (TARGET_VOLUME in world.volumes) == (when != "before-create")
    assert harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


# --- The durable binding --------------------------------------------------------


def _unbound(policy: dict[str, Any], *drop: str) -> dict[str, Any]:
    """A policy as written before the env file was bound, or with half a binding."""
    target = {k: v for k, v in policy["target"].items() if k not in (drop or ("env_sha256", "accepted_defaults"))}
    return {**policy, "target": target}


def test_a_new_migration_needs_the_binding_and_keeps_it_in_the_lock(harness: Harness) -> None:
    reference = harness.grant(auth.MutationAction.M2B_MIGRATION, "unbound", policy=_unbound(POLICY))
    with pytest.raises(guards.MigrationGuardError, match="does not bind an env file"):
        harness.begin(reference)
    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())

    harness.begin().close()
    lock = auth.read_migration_lock(harness.store)
    assert lock["policy"]["target"] == POLICY["target"]


@pytest.mark.parametrize(
    "policy",
    [
        _unbound(POLICY, "env_sha256"),
        _unbound(POLICY, "accepted_defaults"),
        {**POLICY, "target": {**POLICY["target"], "env_sha256": None, "accepted_defaults": None}},
        {**POLICY, "target": {**POLICY["target"], "env_sha256": "not-a-digest"}},
        {**POLICY, "target": {**POLICY["target"], "accepted_defaults": "MODE"}},
        {**POLICY, "target": {**POLICY["target"], "accepted_defaults": ["MODE", "MODE"]}},
    ],
    ids=["no-digest", "no-defaults", "nulls", "bad-digest", "not-a-list", "duplicate"],
)
def test_a_partial_or_malformed_binding_is_refused(policy: dict[str, Any]) -> None:
    with pytest.raises(guards.MigrationGuardError):
        auth.parse_policy(policy)


def test_a_lock_without_the_binding_is_still_recovered_but_claims_none(
    harness: Harness, world: SimulatedDocker
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    lock = harness.on_disk()
    policy = _unbound(lock["policy"])
    older = {**lock, "policy": policy, "policy_sha256": auth.parse_policy(policy).sha256}
    (harness.path / auth.LOCK_NAME).write_text(json.dumps(older))
    assert auth.parse_policy(older["policy"]).guard.target.env_sha256 is None

    with _reopened(harness, world, run) as recovery:
        assert recovery.reconcile().rollback_class == "B"
        recovery.restore_restart_policies(_restore_authorization(harness, run))

    after = harness.on_disk()
    assert (after["policy"], after["policy_sha256"]) == (policy, older["policy_sha256"])


def test_the_lock_holds_the_digest_and_no_env_value(harness: Harness, world: SimulatedDocker) -> None:
    path = _env_file(world, f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={world.secret_root}\nTOKEN={CANARY}\n")
    run = _migrate(harness, world)
    with run:
        run.run_copy(**run.grants)
        run.start_target()

    records = "".join(p.read_text(errors="replace") for p in harness.path.rglob("*") if p.is_file())
    assert CANARY not in records
    assert harness.on_disk()["policy"]["target"]["env_sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()


# --- M2A read-only preflight ----------------------------------------------------


def test_preflight_reports_digest_and_defaulted_variable_names_read_only(root: Path) -> None:
    compose = (
        b"secret: ${TINY_AGENT_LAB_REDIS_SECRET_ROOT:?required}/a\n"
        b"outer: ${OUTER:-${INNER:-x}}\n"
        b"explicit: ${EXPLICIT:-${UNUSED_NESTED:-y}}\n"
    )
    path = _write(root, f"{BASE}EXPLICIT={CANARY}\n")
    before_bytes = path.read_bytes()

    result = env.preflight_env_file(
        str(path),
        uid=os.getuid(),
        gid=os.getgid(),
        compose=compose,
        secret_root=SECRET_ROOT,
    )

    assert result.env_sha256 == hashlib.sha256(before_bytes).hexdigest()
    assert result.defaulted_variables == ("INNER", "OUTER")
    assert path.read_bytes() == before_bytes
    assert list(root.iterdir()) == [path]

    env.verify_env_file(
        str(path),
        uid=os.getuid(),
        gid=os.getgid(),
        approved_sha256=result.env_sha256,
        compose=compose,
        secret_root=SECRET_ROOT,
        accepted_defaults=frozenset(result.defaulted_variables),
    )


@pytest.mark.parametrize(
    ("text", "mode", "message"),
    [
        (f"{BASE}MODE=live\n", 0o644, "not trusted"),
        (f"{BASE}COMPOSE_PROJECT_NAME={CANARY}\n", 0o600, "must not set COMPOSE_PROJECT_NAME"),
        (f"{BASE}DOCKER_HOST={CANARY}\n", 0o600, "must not set DOCKER_HOST"),
        ("MODE=live\n", 0o600, "secret root"),
        (BASE, 0o600, None),
    ],
    ids=["mode", "compose-var", "docker-var", "missing-root", "missing-required"],
)
def test_preflight_refuses_untrusted_or_invalid_env_without_secret_echo(
    root: Path, text: str, mode: int, message: str | None
) -> None:
    compose = COMPOSE if message is not None else b"a: ${REQ:?required}\n"
    expected = message or "must set REQ"
    path = _write(root, text, mode=mode)

    with pytest.raises(guards.MigrationGuardError, match=expected) as caught:
        env.preflight_env_file(
            str(path),
            uid=os.getuid(),
            gid=os.getgid(),
            compose=compose,
            secret_root=SECRET_ROOT,
        )
    assert CANARY not in str(caught.value)
