#!/usr/bin/env python3
"""Read a saved Execution Story v1 JSON file, offline.

Usage: execution_story_reader.py STORY.json [--view plain|technical]

The file is the response body of the story route. It is validated with the
repository's own ``ExecutionStory`` contracts, so only the supported story,
template registry and trace versions are read, and every message must match its
registered template. That checks the form of the file, not where it came from.

No network, credentials or environment settings are used, and nothing is
written except to stdout and stderr. Errors never quote the file's content.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Any

_CONTRACTS = Path(__file__).resolve().parents[1] / "packages" / "contracts" / "src"
if str(_CONTRACTS) not in sys.path:
    sys.path.insert(0, str(_CONTRACTS))

from agent_contracts import (
    EXECUTION_STORY_VERSION,
    ExecutionStory,
    StoryBasisRef,
    StoryStatement,
)
from agent_contracts.execution_story import (
    EXECUTION_STORY_ORDERING,
    EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION,
)
from agent_contracts.trace_projection_v2 import TRACE_V2_CONTRACT_VERSION

MAX_FILE_BYTES = 1_048_576

_VERSIONS = {
    "story_version": EXECUTION_STORY_VERSION,
    "template_registry_version": EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION,
    "trace_version": TRACE_V2_CONTRACT_VERSION,
}
_STORY_KEYS = frozenset({*_VERSIONS, "root_task_id", "ordering", "statements"})
_STATEMENT_KEYS = frozenset({"template_id", "category", "basis", "message"})
_BASIS_OPTIONAL_KEYS = ("task_id", "assignment_id")


class StoryReadError(Exception):
    """A fixed, content-free reason the file could not be read."""


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise StoryReadError("the file repeats a JSON object key")
    return data


def _reject_constant(_: str) -> None:
    raise StoryReadError("the file is not valid JSON")


def _identifier(value: Any, where: str) -> str:
    # Identifiers are printed, so control and formatting characters are refused.
    if not isinstance(value, str) or not value.strip() or not value.isprintable():
        raise StoryReadError(f"{where} has a missing or unsafe identifier")
    return value


def _basis_ref(data: Any, where: str) -> StoryBasisRef:
    if not isinstance(data, dict) or not (
        {"field"} <= set(data) <= {"field", *_BASIS_OPTIONAL_KEYS}
    ):
        raise StoryReadError(f"{where} has a malformed basis reference")
    ids = {key: _identifier(data[key], where) for key in _BASIS_OPTIONAL_KEYS if key in data}
    return StoryBasisRef(field=data["field"], **ids)


def _statement(data: Any, number: int) -> StoryStatement:
    where = f"statement {number}"
    if not isinstance(data, dict) or set(data) != _STATEMENT_KEYS:
        raise StoryReadError(f"{where} does not have exactly the expected fields")
    if not isinstance(data["basis"], list):
        raise StoryReadError(f"{where} has a malformed basis reference")
    try:
        return StoryStatement(
            template_id=data["template_id"],
            category=data["category"],
            basis=tuple(_basis_ref(ref, where) for ref in data["basis"]),
            message=data["message"],
        )
    except (TypeError, ValueError):
        # The contract's own messages can quote file content, so they are dropped.
        raise StoryReadError(f"{where} does not match the template registry") from None


def parse_story(raw: bytes) -> ExecutionStory:
    """Validate the bytes of a saved story. Raises :class:`StoryReadError`."""
    if len(raw) > MAX_FILE_BYTES:
        raise StoryReadError("the file is too large to be a story")
    try:
        data = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_keys,
            parse_constant=_reject_constant,
        )
    except (ValueError, RecursionError):
        raise StoryReadError("the file is not valid JSON") from None
    if not isinstance(data, dict):
        raise StoryReadError("the file does not contain a story object")
    for name, supported in _VERSIONS.items():
        if name not in data:
            raise StoryReadError(f"{name} is missing")
        if type(data[name]) is not int or data[name] != supported:
            raise StoryReadError(f"unsupported {name}; this reader supports {supported}")
    if set(data) != _STORY_KEYS:
        raise StoryReadError("the story does not have exactly the expected fields")
    if data["ordering"] != EXECUTION_STORY_ORDERING:
        raise StoryReadError("unsupported statement ordering")
    if not isinstance(data["statements"], list):
        raise StoryReadError("statements is not a list")
    return ExecutionStory(
        root_task_id=_identifier(data["root_task_id"], "the story"),
        statements=tuple(
            _statement(item, number) for number, item in enumerate(data["statements"], 1)
        ),
    )


def read_story(path: Path) -> ExecutionStory:
    """Read and validate one local file."""
    try:
        if not path.is_file():
            raise StoryReadError("the path is not a readable regular file")
        with path.open("rb") as handle:
            raw = handle.read(MAX_FILE_BYTES + 1)
    except OSError:
        raise StoryReadError("the path is not a readable regular file") from None
    return parse_story(raw)


def _quote(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def _task_prefix(statement: StoryStatement, root_task_id: str, repeated: bool) -> str:
    """Name the basis task IDs where the bare sentence does not say which task.

    That is a sentence that appears more than once, or one resting on a task
    other than the root. The IDs are the recorded ones; none is filled in.
    """
    task_ids = list(dict.fromkeys(ref.task_id for ref in statement.basis if ref.task_id))
    if not task_ids or not (repeated or any(tid != root_task_id for tid in task_ids)):
        return ""
    return f"[task {', '.join(_quote(tid) for tid in task_ids)}] "


def render(story: ExecutionStory, view: str = "plain") -> str:
    """Lay out every statement once, in file order, with its message unchanged."""
    lines = [
        "Execution Story (saved copy; its origin is not verified)",
        f"Root task: {_quote(story.root_task_id)}",
        (
            f"Story version {story.story_version}, "
            f"template registry {story.template_registry_version}, "
            f"trace version {story.trace_version}"
        ),
        f"Statements: {len(story.statements)}",
        "",
    ]
    if view == "plain":
        counts = Counter(statement.message for statement in story.statements)
        for statement in story.statements:
            prefix = _task_prefix(statement, story.root_task_id, counts[statement.message] > 1)
            lines.append(f"- {prefix}{statement.message}")
    elif view == "technical":
        for number, statement in enumerate(story.statements, 1):
            lines += [
                f"[{number}] {statement.template_id}",
                f"    category: {statement.category}",
                f"    message: {statement.message}",
                "    basis:",
            ]
            for ref in statement.basis:
                parts = [f"field={ref.field}"]
                if ref.task_id is not None:
                    parts.append(f"task_id={_quote(ref.task_id)}")
                if ref.assignment_id is not None:
                    parts.append(f"assignment_id={_quote(ref.assignment_id)}")
                lines.append(f"      - {' '.join(parts)}")
    else:
        raise ValueError("view must be 'plain' or 'technical'")
    return "\n".join(lines) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read a saved Execution Story v1 JSON file, offline."
    )
    parser.add_argument("story", type=Path, help="path to the saved story JSON")
    parser.add_argument("--view", choices=("plain", "technical"), default="plain")
    args = parser.parse_args(argv)
    try:
        output = render(read_story(args.story), args.view)
    except StoryReadError as exc:
        print(f"cannot read story: {exc}", file=sys.stderr)
        return 2
    sys.stdout.write(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
