"""ES-3 D3: the independent trace_reader mint utility (Issue #321, ADR-0017 addendum).

Every pepper and token here is synthetic and lives in ``tmp_path``. The
utility is exercised in-process only; nothing runs it against a real
pepper, ``.env`` or host. These tests prove the secret-handling contract:
no secret in argv, stdout, stderr or a log, the token only in a new 0600
file, no pepper normalization, and fixed-message failures that leave no
partial token file.
"""

from __future__ import annotations

import ast
import errno
import json
import os
import re
import stat
from pathlib import Path
from typing import Any

import pytest
from orchestrator.config import Settings, merge_trace_reader_principal
from orchestrator.domain.principal import verify_token

from scripts import mint_trace_reader_principal as mint
from tests.test_issue_adr0016_increment5_recovery import _valid_env

SCRIPT = Path(mint.__file__)
PEPPER = "synthetic-mint-test-pepper-0123456789abcdef"


def _pepper_file(tmp_path: Path, content: bytes = PEPPER.encode(), mode: int = 0o600) -> Path:
    path = tmp_path / "pepper"
    path.write_bytes(content)
    os.chmod(path, mode)
    return path


def _run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], *extra: str, pepper: Path | None = None
) -> tuple[int, str, str, Path]:
    token_out = tmp_path / "token"
    argv = [
        "--pepper-file", str(pepper or _pepper_file(tmp_path)),
        "--token-out", str(token_out),
        *extra,
    ]
    code = mint.main(argv)
    captured = capsys.readouterr()
    return code, captured.out, captured.err, token_out


def test_success_writes_the_token_only_to_a_new_0600_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err, token_out = _run(tmp_path, capsys)
    assert code == 0
    token = token_out.read_text(encoding="utf-8")
    assert stat.S_IMODE(token_out.stat().st_mode) == 0o600
    assert re.fullmatch(r"[A-Za-z0-9_-]{43}", token), "32 random bytes, urlsafe, no newline"
    for stream in (out, err):
        assert token not in stream
        assert PEPPER not in stream
    entry = json.loads(out)
    assert out.count("\n") == 1 and out.endswith("\n")
    assert entry["authorized_capabilities"] == ["trace_reader"]
    assert entry["principal_id"] == mint.DEFAULT_PRINCIPAL_ID
    assert entry["bound_agent_id"] == mint.DEFAULT_BOUND_AGENT_ID
    assert entry["active"] is True
    assert re.fullmatch(r"[0-9a-f]{64}", entry["token_digest"])
    assert verify_token(token, PEPPER, entry["token_digest"])
    assert set(entry) == {
        "principal_id", "bound_agent_id", "token_digest", "authorized_capabilities", "active",
    }


def test_the_minted_entry_loads_through_the_startup_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    code, out, _, _ = _run(tmp_path, capsys)
    assert code == 0
    values = _valid_env()
    monkeypatch.setenv("TASK_DELIVERY_MODE", "authenticated_claim")
    monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
    # The minted digest binds the mint pepper, so the entry must be checked
    # against the same pepper the orchestrator would use. Merge validation and
    # registry validation do not need the pepper to match to accept the shape.
    merged = merge_trace_reader_principal(json.loads(values["RUNTIME_PRINCIPALS_JSON"]), out)
    settings = Settings(
        task_delivery_mode="authenticated_claim",
        runtime_credential_pepper=values["RUNTIME_CREDENTIAL_PEPPER"],
        assignment_proof_pepper=values["ASSIGNMENT_PROOF_PEPPER"],
        runtime_principals=merged,
    )
    assert "principal-trace-reader-1" in settings.runtime_principals


def test_two_mints_are_independent(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    first = tmp_path / "a"
    second = tmp_path / "b"
    first.mkdir()
    second.mkdir()
    _, out_a, _, token_a = _run(first, capsys)
    _, out_b, _, token_b = _run(second, capsys)
    assert token_a.read_text() != token_b.read_text()
    assert json.loads(out_a)["token_digest"] != json.loads(out_b)["token_digest"]


def test_custom_ids_are_validated_and_applied(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _, _ = _run(
        tmp_path, capsys, "--principal-id", "operator-1", "--bound-agent-id", "operator-agent-1"
    )
    assert code == 0
    entry = json.loads(out)
    assert (entry["principal_id"], entry["bound_agent_id"]) == ("operator-1", "operator-agent-1")


@pytest.mark.parametrize(
    "extra",
    [["--principal-id", " "], ["--bound-agent-id", ""], ["--principal-id", ""]],
)
def test_invalid_ids_fail_with_a_fixed_message_and_no_token_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str]
) -> None:
    code, out, err, token_out = _run(tmp_path, capsys, *extra)
    assert code == 1
    assert out == ""
    assert "not valid" in err
    assert not token_out.exists()


def test_an_existing_token_path_is_refused_and_left_untouched(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    token_out = tmp_path / "token"
    token_out.write_text("precious")
    code, out, err, _ = _run(tmp_path, capsys)
    assert code == 1
    assert out == ""
    assert "already exists" in err
    assert token_out.read_text() == "precious"


def test_a_symlinked_token_path_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "elsewhere"
    (tmp_path / "token").symlink_to(target)
    code, out, _, _ = _run(tmp_path, capsys)
    assert code == 1
    assert out == ""
    assert not target.exists()


def test_a_missing_token_directory_is_a_fixed_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = mint.main(
        ["--pepper-file", str(_pepper_file(tmp_path)), "--token-out", str(tmp_path / "no" / "token")]
    )
    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "cannot be created" in captured.err


@pytest.mark.parametrize("mode", [0o640, 0o644, 0o604, 0o660, 0o666])
def test_a_pepper_file_readable_beyond_its_owner_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    code, out, err, token_out = _run(tmp_path, capsys, pepper=_pepper_file(tmp_path, mode=mode))
    assert (code, out) == (1, "")
    assert "only by its owner" in err
    assert PEPPER not in err
    assert not token_out.exists()


def test_a_read_only_owner_pepper_file_is_accepted(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, _, _ = _run(tmp_path, capsys, pepper=_pepper_file(tmp_path, mode=0o400))
    assert code == 0


@pytest.mark.parametrize(
    "content",
    [
        PEPPER.encode() + b"\n",
        b" " + PEPPER.encode(),
        PEPPER.encode() + b" ",
        b"short",
        b"",
        b"\xff\xfe" + PEPPER.encode(),
        b"x" * (mint.MAX_PEPPER_FILE_BYTES + 1),
    ],
)
def test_the_pepper_is_never_normalized_and_bad_peppers_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: bytes
) -> None:
    code, out, err, token_out = _run(tmp_path, capsys, pepper=_pepper_file(tmp_path, content))
    assert (code, out) == (1, "")
    assert err.startswith("mint_trace_reader_principal: ")
    assert PEPPER not in err
    assert not token_out.exists()


def test_a_symlinked_or_missing_or_directory_pepper_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    real = _pepper_file(tmp_path)
    link = tmp_path / "link"
    link.symlink_to(real)
    directory = tmp_path / "dir"
    directory.mkdir()
    for path in (link, tmp_path / "missing", directory):
        sub = tmp_path / f"run-{path.name}"
        sub.mkdir()
        code, out, _, token_out = _run(sub, capsys, pepper=path)
        assert (code, out) == (1, "")
        assert not token_out.exists()


def test_the_cli_has_no_way_to_pass_a_secret_in_argv() -> None:
    for flag in ("--token", "--pepper", "--secret", "--password"):
        with pytest.raises(SystemExit) as caught:
            mint.main(["--pepper-file", "x", "--token-out", "y", flag, "value"])
        assert caught.value.code == 2
    with pytest.raises(SystemExit):
        mint.main([])


def test_source_is_independent_of_governed_tooling_and_never_prints_secrets() -> None:
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
    assert not any("generate_runtime_credentials" in m for m in imported)
    assert not any("candidate_preprod" in m or "recovery" in m for m in imported)
    assert "logging" not in imported
    prints = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "print"
    ]
    assert prints, "the script prints the non-secret entry and a path note"
    for call in prints:
        names = {n.id for n in ast.walk(call) if isinstance(n, ast.Name)}
        attrs = {n.attr for n in ast.walk(call) if isinstance(n, ast.Attribute)}
        # Only the registry entry and the token *path* may be printed.
        assert not ({"token", "pepper"} & names), ast.unparse(call)
        assert not ({"token", "pepper", "pepper_file"} & attrs), ast.unparse(call)
    text = SCRIPT.read_text(encoding="utf-8")
    assert ".env" not in text.replace("``.env``", "").replace("`.env`", "")


# --- Partial-token-file cleanup under fault injection ---------------------------------

KNOWN_TOKEN = "K" * 43
LEAKY = f"leaky-os-message-{KNOWN_TOKEN}"


def _boom(code: int, message: str = LEAKY) -> Any:
    def raiser(*args: Any, **kwargs: Any) -> Any:
        raise OSError(code, message)

    return raiser


def _assert_safe(out: str, err: str) -> None:
    assert out == ""
    for forbidden in (KNOWN_TOKEN, LEAKY, PEPPER):
        assert forbidden not in err
    assert "Traceback" not in err


def test_a_write_failure_removes_the_partial_file_and_names_the_errno(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as m:
        m.setattr(mint.secrets, "token_urlsafe", lambda n: KNOWN_TOKEN)
        m.setattr(mint.os, "fsync", _boom(errno.ENOSPC))
        code, out, err, token_out = _run(tmp_path, capsys)
    assert code == 1
    assert "token output file cannot be written (ENOSPC)" in err
    assert "could not be removed" not in err
    assert not token_out.exists()
    _assert_safe(out, err)


@pytest.mark.parametrize(
    ("cleanup_error", "cleanup_name"),
    [
        (PermissionError(errno.EACCES, LEAKY), "EACCES"),
        (OSError(errno.EBUSY, LEAKY), "EBUSY"),
        (OSError(LEAKY), "unknown"),
    ],
)
def test_a_failing_cleanup_does_not_hide_the_write_failure_or_leak(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    cleanup_error: OSError,
    cleanup_name: str,
) -> None:
    def unlink_fails(self: Path, missing_ok: bool = False) -> None:
        raise cleanup_error

    with monkeypatch.context() as m:
        m.setattr(mint.secrets, "token_urlsafe", lambda n: KNOWN_TOKEN)
        m.setattr(mint.os, "fsync", _boom(errno.ENOSPC))
        m.setattr(Path, "unlink", unlink_fails)
        code, out, err, token_out = _run(tmp_path, capsys)
    # main reports and returns; no raw OSError escapes.
    assert code == 1
    assert "token output file cannot be written (ENOSPC)" in err
    assert f"partial file could not be removed ({cleanup_name})" in err
    assert f"remove it manually: {token_out}" in err
    # The partial file really is still there, so the operator must be told.
    assert token_out.exists()
    _assert_safe(out, err)


def test_write_token_file_raises_only_mint_error_when_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "token"
    with monkeypatch.context() as m:
        m.setattr(mint.os, "fsync", _boom(errno.EIO))
        m.setattr(Path, "unlink", lambda self, missing_ok=False: _boom(errno.EPERM)())
        with pytest.raises(mint.MintError) as caught:
            mint.write_token_file(target, KNOWN_TOKEN)
    assert caught.value.__cause__ is None
    assert "(EIO)" in str(caught.value) and "(EPERM)" in str(caught.value)
    assert KNOWN_TOKEN not in str(caught.value) and LEAKY not in str(caught.value)


def test_an_fdopen_failure_closes_the_descriptor_and_removes_the_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    real_close, real_open = os.close, os.open
    events: list[tuple[str, int, str]] = []

    def recording_close(fd: int) -> None:
        events.append(("close", fd, ""))
        real_close(fd)

    def recording_open(path: Any, flags: int, mode: int = 0o777, **kw: Any) -> int:
        fd = real_open(path, flags, mode, **kw)
        events.append(("open", fd, str(path)))
        return fd

    with monkeypatch.context() as m:
        m.setattr(mint.secrets, "token_urlsafe", lambda n: KNOWN_TOKEN)
        m.setattr(mint.os, "fdopen", _boom(errno.EMFILE))
        m.setattr(mint.os, "open", recording_open)
        m.setattr(mint.os, "close", recording_close)
        code, out, err, token_out = _run(tmp_path, capsys)
    assert code == 1
    assert "token output file cannot be written (EMFILE)" in err
    assert not token_out.exists()
    # Descriptor numbers are reused (the pepper read used one first), so count
    # closes only after the token file was opened: exactly one, of its own fd.
    start = next(i for i, e in enumerate(events) if e[0] == "open" and e[2] == str(token_out))
    token_fd = events[start][1]
    assert [e for e in events[start + 1 :] if e[0] == "close"] == [("close", token_fd, "")]
    _assert_safe(out, err)


def test_success_is_unaffected_by_the_hardened_cleanup(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _, token_out = _run(tmp_path, capsys)
    assert code == 0 and token_out.exists() and json.loads(out)
