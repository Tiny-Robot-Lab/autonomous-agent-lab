"""Console timestamp display: the formatter and its two consumers.

The functions are cut out of ``index.html`` and run unchanged in a JavaScript
engine (``node``, or ``jsc`` on macOS) with the DOM stubbed. This is not browser
or layout evidence.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

INDEX = Path(__file__).resolve().parents[1] / (
    "services/orchestrator/src/orchestrator/presentation/index.html"
)
JSC = Path("/System/Library/Frameworks/JavaScriptCore.framework/Versions/A/Helpers/jsc")


def _engine() -> str | None:
    return shutil.which("node") or (str(JSC) if JSC.exists() else None)


def _function(name: str) -> str:
    source = INDEX.read_text(encoding="utf-8")
    start = source.index(f"    function {name}(")
    return source[start : source.index("\n    }\n", start) + len("\n    }\n")]


def _esc() -> str:
    source = INDEX.read_text(encoding="utf-8")
    start = source.index("    const esc = ")
    return source[start : source.index(";\n\n", start) + 1]


def _run(tmp_path: Path, script: str) -> Any:
    engine = _engine()
    if engine is None:
        # Skipping is for local machines only; the CI gate must run these.
        missing = "no JavaScript engine (node or jsc) is available"
        if os.environ.get("CI"):
            pytest.fail(missing)
        pytest.skip(missing)
    path = tmp_path / "harness.js"
    path.write_text(
        "const emit = typeof print === 'function' ? print : console.log;\n" + script,
        encoding="utf-8",
    )
    # A non-UTC host zone, so output that follows local time would be caught.
    done = subprocess.run(
        [engine, str(path)],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
        env={**os.environ, "TZ": "Pacific/Chatham"},
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return json.loads(done.stdout)


FORMAT_CASES = [
    ("2026-12-23T10:11:12Z", "2026-12-23 10:11:12 UTC"),
    # The shape datetime.now(UTC).isoformat() produces.
    ("2026-12-23T10:11:12.987654+00:00", "2026-12-23 10:11:12 UTC"),
    ("2026-12-23 10:11:12+0000", "2026-12-23 10:11:12 UTC"),
    ("2026-12-23T10:11Z", "2026-12-23 10:11:00 UTC"),
    ("2026-12-31T23:30:00-01:00", "2027-01-01 00:30:00 UTC"),
    ("2027-01-01T00:15:00+05:45", "2026-12-31 18:30:00 UTC"),
    ("2028-02-29T00:00:00Z", "2028-02-29 00:00:00 UTC"),
    ("0099-01-02T03:04:05Z", "0099-01-02 03:04:05 UTC"),
]

# Zone-less, malformed and out-of-range values keep their original text.
UNCHANGED = [
    "2026-12-23T10:11:12",
    "2026-12-23T10:11:12.123456",
    "2026-12-23",
    "not-a-date",
    "2026-02-30T00:00:00Z",
    "2027-02-29T00:00:00Z",
    "2026-13-01T00:00:00Z",
    "2026-12-23T24:00:00Z",
    "2026-12-23T10:60:00Z",
    "2026-12-23T10:11:12+24:00",
    "9999-12-31T23:00:00-02:00",
    "Wed, 23 Dec 2026 10:11:12 GMT",
    " 2026-12-23T10:11:12Z",
]


def test_format_time(tmp_path: Path) -> None:
    inputs = [value for value, _ in FORMAT_CASES] + UNCHANGED + ["", None, "  "]
    result = _run(
        tmp_path,
        _function("formatTime") + f"emit(JSON.stringify({json.dumps(inputs)}.map(formatTime)));",
    )
    assert result == [want for _, want in FORMAT_CASES] + UNCHANGED + ["unknown"] * 3


@pytest.mark.parametrize(
    ("timestamp", "shown"),
    [
        ("2026-12-23T10:11:12.5+00:00", "2026-12-23 10:11:12 UTC"),
        ("2026-12-23T10:11:12", "2026-12-23T10:11:12"),
        ("<bad>", "&lt;bad&gt;"),
        ("", "unknown"),
        (None, "unknown"),
        ("  ", "unknown"),
    ],
)
def test_routing_diagnostics_timestamp(tmp_path: Path, timestamp: str | None, shown: str) -> None:
    decision = {} if timestamp is None else {"decision_timestamp": timestamp}
    script = (
        "const el = () => ({ innerHTML: '', className: '', textContent: '', style: {},\n"
        "  classList: { add() {}, remove() {}, toggle() {} }, setAttribute() {} });\n"
        "const routingPipelineEl = el(), pipelineStepperEl = el(), routingRationaleEl = el(),\n"
        "  routingDiagContentEl = el(), routingDiagnosticsEl = el(), routingStatusEl = el(),\n  routingDisclosureEl = el();\n"
        "const friendlyAgentName = id => id;\n"
        "const updateRoutingObservation = () => {};\n"
        + _esc()
        + _function("formatTime")
        + _function("renderRoutingPipeline")
        + f"renderRoutingPipeline({json.dumps(decision)}, false);\n"
        "emit(JSON.stringify(routingDiagContentEl.innerHTML));"
    )
    html = _run(tmp_path, script)
    assert f"<strong>Timestamp:</strong> <code>{shown}</code>" in html


@pytest.mark.parametrize(
    ("timestamp", "shown"),
    [
        ("2026-12-23T23:59:59-00:30", "2026-12-24 00:29:59 UTC"),
        ("2026-12-23T10:11:12", "2026-12-23T10:11:12"),
        ("<bad>", "&lt;bad&gt;"),
        ("", "unknown"),
        ("  ", "unknown"),
        (None, "unknown"),
    ],
)
def test_activity_timeline_timestamp(tmp_path: Path, timestamp: str | None, shown: str) -> None:
    event = {"agent_id": "worker-1", "state": "working"}
    events = [event if timestamp is None else {**event, "occurred_at": timestamp}]
    script = (
        "const eventsContainer = { innerHTML: '', querySelectorAll: () => [] };\n"
        "const document = {};\n"
        "const parseToolTelemetry = () => null, parseFallbackTransition = () => null;\n"
        "const friendlyAgentName = id => id;\n"
        + _esc()
        + _function("formatTime")
        + "".join(
            _function(name)
            for name in (
                "shortTaskId",
                "taskIdHtml",
                "captureTaskRefs",
                "restoreTaskRefs",
                "updateEventsContent",
                "renderEvents",
            )
        )
        + f"renderEvents({json.dumps(events)});\n"
        "emit(JSON.stringify(eventsContainer.innerHTML));"
    )
    html = _run(tmp_path, script)
    assert f'<span class="timeline-time">{shown}</span>' in html


@pytest.mark.parametrize("ci", ["true", ""])
def test_missing_engine_fails_in_ci_and_skips_elsewhere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ci: str
) -> None:
    monkeypatch.setattr(f"{__name__}._engine", lambda: None)
    monkeypatch.setenv("CI", ci)
    expected = pytest.fail.Exception if ci else pytest.skip.Exception
    with pytest.raises(expected):
        _run(tmp_path, "")
