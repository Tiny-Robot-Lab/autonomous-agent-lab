"""Offline Execution Story reader. All stories here are synthetic.

Stories are produced by the real template engine from in-memory projections;
no saved or retained story file is used.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from agent_contracts import ExecutionStory, build_execution_story

from scripts.execution_story_reader import (
    MAX_FILE_BYTES,
    StoryReadError,
    main,
    parse_story,
    render,
)
from tests.test_issue_321_es1c_execution_story import (
    initial,
    projection,
    scenarios,
    turn,
    wave,
)

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "execution_story_reader.py"
SECRET = "SENTINEL-do-not-echo"


def story() -> ExecutionStory:
    return build_execution_story(
        projection(
            status="completed",
            wave_=wave(),
            child_statuses=("completed", "failed", "completed"),
            root_turns=(initial(),),
            child_turns={"child-1": (turn("child-1", "assign-c1"),)},
        )
    )


def payload() -> dict[str, Any]:
    return story().to_dict()


def encode(data: Any) -> bytes:
    return json.dumps(data).encode()


def plain_messages(text: str) -> list[str]:
    return [
        re.sub(r'^\[task "[^]]*"\] ', "", line[2:])
        for line in text.splitlines()
        if line.startswith("- ")
    ]


@pytest.mark.parametrize("name", sorted(scenarios()))
def test_every_statement_is_rendered_once_with_its_message_unchanged(name: str) -> None:
    built = build_execution_story(scenarios()[name])
    parsed = parse_story(built.to_json().encode())
    assert parsed == built

    expected = [s.message for s in built.statements]
    assert plain_messages(render(parsed)) == expected

    technical = render(parsed, "technical").splitlines()
    assert [
        line[len("    message: ") :] for line in technical if line.startswith("    message: ")
    ] == expected
    assert [line.split(" ", 1)[1] for line in technical if line.startswith("[")] == [
        s.template_id for s in built.statements
    ]
    assert [
        line[len("    category: ") :] for line in technical if line.startswith("    category: ")
    ] == [s.category for s in built.statements]
    assert sum(line.startswith("      - field=") for line in technical) == sum(
        len(s.basis) for s in built.statements
    )


def test_technical_view_shows_recorded_basis_and_task_ids() -> None:
    text = render(story(), "technical")
    assert '      - field=lifecycle_status task_id="child-2"\n' in text
    assert '      - field=execution_kind task_id="root-1" assignment_id="assign-1"\n' in text


def test_plain_view_keeps_the_recorded_distinctions() -> None:
    text = render(story())
    assert "recorded barrier policy is WAIT_ALL" in text
    assert "does not assert any child's outcome" in text
    assert "A required child task is recorded as failed." in text
    assert "The execution kind of this turn is not recorded." in text
    assert text.count("A turn is recorded as an initial execution.") == 1
    assert "This does not show that none occurred." in text
    assert "Their order is not a timeline." in text


def test_plain_view_tells_repeated_child_statements_apart() -> None:
    text = render(story())
    done = "A required child task is recorded as completed."
    assert f'- [task "child-1"] {done}\n' in text
    assert f'- [task "child-3"] {done}\n' in text
    # A sentence used once is still ambiguous when it rests on a child.
    assert '- [task "child-2"] A required child task is recorded as failed.' in text
    # The same sentence on two tasks.
    assert '- [task "child-2"] No turn is recorded for this task.\n' in text
    assert '- [task "child-3"] No turn is recorded for this task.\n' in text
    # A unique statement about the root needs no prefix.
    assert "- The root task is recorded as completed." in text


def test_plain_view_adds_no_task_id_when_the_basis_has_none() -> None:
    data = payload()
    repeated = data["statements"][-1]
    assert all("task_id" not in ref for ref in repeated["basis"])
    data["statements"] += [repeated]
    text = render(parse_story(encode(data)))
    assert text.splitlines().count(f"- {repeated['message']}") == 2


def test_plain_view_names_every_basis_task_without_choosing_one() -> None:
    data = payload()
    child = next(s for s in data["statements"] if s["basis"][0].get("task_id") == "child-1")
    child["basis"].append({"field": "lifecycle_status", "task_id": "child-9"})
    text = render(parse_story(encode(data)))
    assert f'- [task "child-1", "child-9"] {child["message"]}' in text


def test_output_is_deterministic_and_follows_file_order() -> None:
    data = payload()
    assert render(parse_story(encode(data))) == render(parse_story(encode(data)))
    data["statements"].reverse()
    reordered = render(parse_story(encode(data)))
    assert plain_messages(reordered) == [s["message"] for s in data["statements"]]


@pytest.mark.parametrize("name", ["story_version", "template_registry_version", "trace_version"])
@pytest.mark.parametrize("value", [0, 3, "1", 1.0, True, None])
def test_unsupported_version_is_rejected(name: str, value: Any) -> None:
    data = payload()
    data[name] = value
    with pytest.raises(StoryReadError, match=f"unsupported {name}"):
        parse_story(encode(data))


@pytest.mark.parametrize("key", sorted(payload()))
def test_missing_story_field_is_rejected(key: str) -> None:
    data = payload()
    del data[key]
    with pytest.raises(StoryReadError):
        parse_story(encode(data))


@pytest.mark.parametrize("key", ["template_id", "category", "basis", "message"])
def test_missing_statement_field_is_rejected(key: str) -> None:
    data = payload()
    del data["statements"][2][key]
    with pytest.raises(StoryReadError, match="^statement 3 "):
        parse_story(encode(data))


def _set(path: tuple[Any, ...], value: Any) -> bytes:
    data = payload()
    target: Any = data
    for step in path[:-1]:
        target = target[step]
    target[path[-1]] = value
    return encode(data)


FIRST = ("statements", 0)
REF = (*FIRST, "basis", 0)


@pytest.mark.parametrize(
    "raw",
    [
        _set(("extra",), SECRET),
        _set((*FIRST, "extra"), SECRET),
        _set((*FIRST, "template_id"), SECRET),
        _set((*FIRST, "template_id"), [SECRET]),
        _set((*FIRST, "category"), SECRET),
        _set((*FIRST, "message"), SECRET),
        _set((*FIRST, "message"), None),
        _set((*FIRST, "basis"), []),
        _set((*FIRST, "basis"), SECRET),
        _set(REF, SECRET),
        _set(REF, {}),
        _set((*REF, "field"), SECRET),
        _set((*REF, "field"), {SECRET: 1}),
        _set((*REF, "extra"), SECRET),
        _set((*REF, "task_id"), None),
        _set((*REF, "task_id"), ""),
        _set((*REF, "task_id"), f"{SECRET}\x1b[2J"),
        _set((*REF, "task_id"), f"{SECRET}\n- forged"),
        _set((*REF, "assignment_id"), "assignment-without-task"),
        _set(("root_task_id",), f"{SECRET}\u202e"),
        _set(("root_task_id",), "\ud800"),
        _set(("root_task_id",), 7),
        _set(("ordering",), SECRET),
        _set(("statements",), {SECRET: 1}),
        _set(("statements", 0), SECRET),
        encode([SECRET]),
        encode(SECRET),
    ],
)
def test_adversarial_content_is_rejected_without_echoing_it(raw: bytes) -> None:
    with pytest.raises(StoryReadError) as caught:
        parse_story(raw)
    assert SECRET not in str(caught.value)
    assert caught.value.__suppress_context__ or caught.value.__context__ is None


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        f"{{{SECRET}".encode(),
        b"\xff\xfe",
        b"\xef\xbb\xbf{}",
        b'{"story_version": NaN}',
        b"[" * 100_000,
        b'{"story_version": ' + b"9" * 5000 + b"}",
        b'{"story_version": 1, "story_version": 1}',
        b" " * (MAX_FILE_BYTES + 1),
    ],
)
def test_malformed_input_is_rejected(raw: bytes) -> None:
    with pytest.raises(StoryReadError) as caught:
        parse_story(raw)
    assert SECRET not in str(caught.value)


def test_cli_reads_a_file_and_reports_errors_safely(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    good = tmp_path / "story.json"
    good.write_text(story().to_json(), encoding="utf-8")
    assert main([str(good)]) == 0
    assert capsys.readouterr().out == render(story())

    bad = tmp_path / "bad.json"
    bad.write_text(f'{{"token": "{SECRET}"}}', encoding="utf-8")
    for path in (bad, tmp_path, tmp_path / "absent.json"):
        assert main([str(path)]) == 2
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.startswith("cannot read story: ")
        assert SECRET not in captured.err


def test_script_runs_standalone(tmp_path: Path) -> None:
    path = tmp_path / "story.json"
    path.write_text(story().to_json(), encoding="utf-8")
    done = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), str(path), "--view", "technical"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
        cwd=tmp_path,
        env={},
    )
    assert (done.returncode, done.stderr) == (0, "")
    assert done.stdout == render(story(), "technical")


def test_reader_imports_no_network_or_environment_modules() -> None:
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    imported = {
        (node.module if isinstance(node, ast.ImportFrom) else alias.name).split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in node.names
    }
    assert imported == {
        "__future__",
        "argparse",
        "json",
        "sys",
        "collections",
        "pathlib",
        "typing",
        "agent_contracts",
    }
