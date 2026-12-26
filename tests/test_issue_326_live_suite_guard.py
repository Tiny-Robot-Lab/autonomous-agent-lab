"""Hermetic checks on the opt-in live suite for Issue #326. No Docker, no Redis.

They show that the live tests stay out of a plain run, that their consistency
check can fail, and that their cleanup removes only what they created. They say
nothing about how real Redis behaves.
"""

import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts import redis_acl_live_harness as harness
from tests import test_issue_326_live_redis_snapshots as live_suite

REPO = Path(__file__).resolve().parents[1]
LIVE_FILE = "tests/test_issue_326_live_redis_snapshots.py"


def _collect(*arguments: str) -> str:
    return subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider"]
        + [LIVE_FILE, *arguments],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    ).stdout


def test_live_tests_run_only_when_their_marker_is_selected() -> None:
    assert "::" not in _collect()
    selected = [line for line in _collect("-m", "live_redis_acl").splitlines() if "::" in line]
    for level in ("l1", "l2", "l3", "l4", "l5", "l6"):
        assert [line for line in selected if f"::test_{level}_" in line], level
    assert all("::test_l" in line for line in selected)


def _answer(parent: str, state: str, resolution: str | None, *statuses: str) -> dict[str, Any]:
    children = [
        {
            "task_id": f"c{index}",
            "status": status,
            "terminal_status": status if status in live_suite.TERMINAL else None,
        }
        for index, status in enumerate(statuses)
    ]
    resolved = resolution not in (None, "CANCELLED")
    return {
        "has_collaboration": True,
        "parent_status": parent,
        "continuation_state": state,
        "wave_resolution": resolution,
        "children": children,
        "contributions": [
            {"child_task_id": child["task_id"], "status": child["status"]} for child in children
        ]
        if resolved
        else [],
    }


def test_consistency_check_accepts_whole_answers_and_rejects_mixed_ones() -> None:
    waiting = ("waiting_for_children", "active", None)
    done = ("completed", "completed")
    for whole in (
        _answer(*waiting, "completed", "pending"),
        _answer("resumable", "released", "SATISFIED", *done),
        _answer("cancelled", "closed", "CANCELLED", "completed", live_suite.RESIDUAL),
    ):
        assert live_suite.violated(whole) == []

    late_row = _answer(*waiting, "working", "pending")
    late_row["children"][0]["terminal_status"] = "completed"
    late_contribution = _answer("resumable", "released", "SATISFIED", *done)
    late_contribution["contributions"].pop()
    mixed = {
        "I3": _answer("waiting_for_children", "released", "SATISFIED", *done),
        "I4": _answer("cancelled", "active", "CANCELLED", "completed", live_suite.RESIDUAL),
        "I5": _answer(*waiting, *done),
        "I6": late_row,
        "contributions": late_contribution,
    }
    for invariant, answer in mixed.items():
        assert invariant in live_suite.violated(answer)


class FakeDocker:
    """Tracks the objects a harness run creates and removes."""

    def __init__(self) -> None:
        self.objects = {"container": {"other"}, "network": {"other"}, "volume": {"other"}}
        self.healthy = True

    def __call__(self, arguments: list[str], **_: object) -> harness.CliResult:
        command = arguments[1:]
        output = ""
        if command[0] == "run":
            self.objects["container"].add(command[command.index("--name") + 1])
        elif command[0] in self.objects and command[1] == "create":
            self.objects[command[0]].add(command[-1])
        elif command[0] in self.objects and command[1] == "rm":
            self.objects[command[0]].remove(command[-1])
        elif command[0] in self.objects and command[1] == "inspect":
            return harness.CliResult(int(command[-1] not in self.objects[command[0]]), "", "")
        elif command[0] == "inspect":
            output = "running" if self.healthy else "exited"
        elif command[0] == "port":
            output = "127.0.0.1:50000\n"
        elif command[0] in ("ps", "volume", "network"):
            output = "\n".join(self.objects["container" if command[0] == "ps" else command[0]])
        return harness.CliResult(0, output, "")


@pytest.mark.parametrize("failure", [None, "startup", "test"])
def test_cleanup_removes_exactly_what_was_created(
    monkeypatch: pytest.MonkeyPatch, failure: str | None
) -> None:
    docker = FakeDocker()
    docker.healthy = failure != "startup"
    monkeypatch.setattr(harness, "_run_docker", docker)
    monkeypatch.setattr(live_suite, "_run_docker", docker)
    entered = []
    try:
        with live_suite.disposable_cluster() as cluster:
            entered.append(cluster)
            assert len(live_suite._leftovers(cluster.token)) == 3
            if failure == "test":
                raise RuntimeError("a live test failed")
    except (RuntimeError, harness.HarnessError):
        assert failure is not None
    else:
        assert failure is None
    assert bool(entered) is (failure != "startup")
    assert docker.objects == {"container": {"other"}, "network": {"other"}, "volume": {"other"}}
