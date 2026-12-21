"""Failure-injection tests for the two shell blocks Amendment A1 added to the runbook.

The blocks are extracted from the runbook text itself, so these tests fail if the
documented command drifts from what was exercised. Offline: stub Compose output,
a throwaway git repository, no host, secret or network.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

RUNBOOK = (
    Path(__file__).parents[1]
    / "docs"
    / "review"
    / "adr-0016-preprod-candidate-replacement-runbook-draft.md"
).read_text(encoding="utf-8")
KEY = "TRACE_READER_PRINCIPAL_JSON"
BASE_ENV = {"REDIS_URL": None, "RUNTIME_PRINCIPALS_JSON": None, "APP_ENV": "x"}

needs_tools = pytest.mark.skipif(
    shutil.which("jq") is None or shutil.which("bash") is None, reason="jq and bash required"
)


def _env_names_block() -> str:
    start = RUNBOOK.index("env_names_check() (")
    end = RUNBOOK.index("\nenv_names_check\n", start) + len("\nenv_names_check\n")
    return RUNBOOK[start:end]


def _compose_json(orchestrator_env: dict[str, object | None], worker_env: dict[str, object | None] | None = None) -> str:
    services: dict[str, object] = {"orchestrator": {"environment": orchestrator_env}}
    if worker_env is not None:
        services["worker"] = {"environment": worker_env}
    return json.dumps({"services": services})


def _run_env_names(
    tmp_path: Path,
    old_json: str | None,
    new_json: str | None,
    *,
    diff_stub: str = "",
    evidence_dir: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    stub = tmp_path / "stub"
    stub.mkdir(exist_ok=True)
    for name, text in (("old", old_json), ("new", new_json)):
        if text is not None:
            (stub / f"{name}.json").write_text(text, encoding="utf-8")
    evidence = evidence_dir or tmp_path / "evidence"
    if evidence_dir is None:
        evidence.mkdir(exist_ok=True)
    block = (
        _env_names_block()
        .replace("<OLD_DIR>", str(stub / "old"))
        .replace("<NEW_DIR>", str(stub / "new"))
        .replace("<EVIDENCE_DIR>", str(evidence))
    )
    assert "<ENV_FILE>" not in block  # the diagnostic must not carry a literal placeholder
    script = f'dc() {{ cat "{stub}/$(basename "$1").json"; }}\n{diff_stub}\n{block}'
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=False)


def _last(result: subprocess.CompletedProcess[str]) -> str:
    return result.stdout.strip().splitlines()[-1] if result.stdout.strip() else ""


@needs_tools
def test_env_names_identical_prints_ok(tmp_path: Path) -> None:
    doc = _compose_json(BASE_ENV)
    result = _run_env_names(tmp_path, doc, doc)
    assert result.returncode == 0 and _last(result).startswith("OK:")


@needs_tools
def test_env_names_with_only_the_reviewed_key_prints_ok(tmp_path: Path) -> None:
    result = _run_env_names(tmp_path, _compose_json(BASE_ENV), _compose_json({**BASE_ENV, KEY: None}))
    assert result.returncode == 0 and "reviewed key only" in _last(result)


@pytest.mark.parametrize(
    "new_env, worker_env",
    [
        ({**BASE_ENV, KEY: None, "EXTRA": None}, None),  # extra key beside the reviewed one
        ({**BASE_ENV, "EXTRA": None}, None),  # extra key, no reviewed one
        ({"REDIS_URL": None, "RUNTIME_PRINCIPALS_JSON": None, KEY: None}, None),  # removed key
        (BASE_ENV, {KEY: None}),  # reviewed key in the wrong service
    ],
)
@needs_tools
def test_env_names_any_other_difference_prints_stop(
    tmp_path: Path, new_env: dict[str, object | None], worker_env: dict[str, object | None] | None
) -> None:
    old_worker = {} if worker_env is not None else None
    result = _run_env_names(
        tmp_path, _compose_json(BASE_ENV, old_worker), _compose_json(new_env, worker_env)
    )
    assert result.returncode != 0 and _last(result).startswith("STOP:")


@needs_tools
def test_env_names_upstream_failure_prints_stop(tmp_path: Path) -> None:
    result = _run_env_names(tmp_path, _compose_json(BASE_ENV), None)  # dc fails for the new bundle
    assert result.returncode != 0 and _last(result).startswith("STOP:")


@pytest.mark.parametrize("bad", ["not json", "{}", '{"services": 7}'])
@needs_tools
def test_env_names_malformed_or_empty_compose_prints_stop(tmp_path: Path, bad: str) -> None:
    result = _run_env_names(tmp_path, _compose_json(BASE_ENV), bad)
    assert result.returncode != 0 and _last(result).startswith("STOP:")


@needs_tools
def test_env_names_empty_name_list_prints_stop(tmp_path: Path) -> None:
    empty = json.dumps({"services": {"orchestrator": {}}})
    result = _run_env_names(tmp_path, empty, empty)
    assert result.returncode != 0 and "empty" in _last(result)


@needs_tools
def test_env_names_diff_error_is_not_treated_as_a_difference_or_a_match(tmp_path: Path) -> None:
    doc = _compose_json(BASE_ENV)
    result = _run_env_names(tmp_path, doc, doc, diff_stub="diff() { return 2; }")
    assert result.returncode != 0 and "diff failed" in _last(result)


@needs_tools
def test_env_names_unwritable_evidence_dir_prints_stop(tmp_path: Path) -> None:
    doc = _compose_json(BASE_ENV)
    result = _run_env_names(tmp_path, doc, doc, evidence_dir=tmp_path / "missing" / "dir")
    assert result.returncode != 0 and _last(result).startswith("STOP:")


@needs_tools
def test_env_names_output_never_contains_values(tmp_path: Path) -> None:
    secret = "super-secret-value"
    doc = _compose_json({**BASE_ENV, "APP_ENV": secret})
    result = _run_env_names(tmp_path, doc, _compose_json({**BASE_ENV, "APP_ENV": secret, "X": secret}))
    assert secret not in result.stdout + result.stderr


# --- section 5: compose.yaml one-line difference, including blank-line handling (N7)


def _compose_eq_statement() -> str:
    match = re.search(
        r'^eq "\$\(git diff -U0 --no-color --no-ext-diff 3e916a\w+ "<NEW_SOURCE_COMMIT>" -- compose\.yaml[^\n]*\n[^\n]*"compose\.yaml: reviewed pass-through only"',
        RUNBOOK,
        re.MULTILINE,
    )
    assert match, "reviewed compose.yaml eq statement not found in the runbook"
    return match.group(0)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _run_compose_eq(repo: Path, base: str, new: str) -> subprocess.CompletedProcess[str]:
    statement = (
        _compose_eq_statement()
        .replace("3e916a199306b710d085a282a31b1c9e28e56095", base)
        .replace("<NEW_SOURCE_COMMIT>", new)
    )
    script = (
        'eq() { if [ -n "$1" ] && [ "$1" = "$2" ]; then echo "OK: $3"; else echo "STOP: $3" >&2; return 1; fi; }\n'
        + statement
    )
    return subprocess.run(["bash", "-c", script], cwd=repo, capture_output=True, text=True, check=False)


COMPOSE_BASE = "services:\n  orchestrator:\n    environment:\n      RUNTIME_PRINCIPALS_JSON:\n      OTHER: 1\n"


@pytest.mark.parametrize(
    "new_text, expect_ok",
    [
        (COMPOSE_BASE.replace("RUNTIME_PRINCIPALS_JSON:\n", f"RUNTIME_PRINCIPALS_JSON:\n      {KEY}:\n"), True),
        (COMPOSE_BASE, False),  # no change
        (COMPOSE_BASE.replace("OTHER: 1\n", f"OTHER: 1\n      {KEY}:\n\n"), False),  # extra blank line
        (COMPOSE_BASE.replace("RUNTIME_PRINCIPALS_JSON:\n", f"RUNTIME_PRINCIPALS_JSON:\n      {KEY}:\n").replace("OTHER: 1", "OTHER: 2"), False),
        (COMPOSE_BASE.replace("RUNTIME_PRINCIPALS_JSON:\n", f"RUNTIME_PRINCIPALS_JSON:\n      {KEY}:\n\n"), False),
        (COMPOSE_BASE.replace("RUNTIME_PRINCIPALS_JSON:\n", f"RUNTIME_PRINCIPALS_JSON:\n      {KEY}:\n").rstrip("\n"), False),  # newline at EOF removed
    ],
)
def test_compose_yaml_difference_check_fails_closed_including_blank_lines(
    tmp_path: Path, new_text: str, expect_ok: bool
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    (repo / "compose.yaml").write_text(COMPOSE_BASE, encoding="utf-8")
    _git(repo, "add", "compose.yaml")
    _git(repo, "commit", "-q", "-m", "base")
    base = _git(repo, "rev-parse", "HEAD")
    (repo / "compose.yaml").write_text(new_text, encoding="utf-8")
    _git(repo, "commit", "-q", "-am", "new", "--allow-empty")
    new = _git(repo, "rev-parse", "HEAD")
    result = _run_compose_eq(repo, base, new)
    assert (result.returncode == 0) is expect_ok
