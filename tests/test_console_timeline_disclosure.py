"""Activity Timeline progressive disclosure (Issue #291).

The console functions are cut out of ``index.html`` and run unchanged in a
JavaScript engine against a stub DOM. Opening, closing and keyboard operation
are native ``<details>`` behaviour, so only the markup that provides it is
checked here. This is not browser or assistive-technology evidence.
"""

from __future__ import annotations

import json
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import pytest

from tests.test_console_timestamps import INDEX, _function, _run


def _source() -> str:
    return INDEX.read_text(encoding="utf-8")


class _Timeline(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.elements: dict[str, tuple[str, dict[str, str | None]]] = {}
        self.ancestors: dict[str, list[str]] = {}
        self._open: list[tuple[str, str | None]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        element_id = values.get("id")
        if element_id:
            self.elements[element_id] = (tag, values)
            self.ancestors[element_id] = [i for _, i in self._open if i]
        if tag not in {"br", "hr", "img", "input", "link", "meta"}:
            self._open.append((tag, element_id))

    def handle_endtag(self, tag: str) -> None:
        for index in range(len(self._open) - 1, -1, -1):
            if self._open[index][0] == tag:
                del self._open[index:]
                return


def _markup() -> _Timeline:
    parser = _Timeline()
    parser.feed(_source())
    return parser


def test_timeline_is_a_native_disclosure_that_starts_collapsed() -> None:
    markup = _markup()
    tag, attrs = markup.elements["timeline-disclosure"]
    assert tag == "details"
    assert "open" not in attrs
    assert markup.elements["timeline-summary"][0] == "summary"
    assert "timeline-disclosure" in markup.ancestors["timeline-summary"]
    assert "timeline-disclosure" in markup.ancestors["events"]
    # The heading stays a heading outside the control.
    assert "timeline-disclosure" not in markup.ancestors["timeline-heading"]


def test_polling_rewrites_are_not_a_live_region() -> None:
    markup = _markup()
    for element_id in ("timeline-disclosure", "timeline-summary", "events"):
        attrs = markup.elements[element_id][1]
        assert "aria-live" not in attrs
        assert "role" not in attrs
        for ancestor in markup.ancestors[element_id]:
            assert "aria-live" not in markup.elements[ancestor][1]


def test_script_never_opens_closes_or_focuses_the_disclosure() -> None:
    source = _source()
    assert "getElementById('timeline-disclosure')" not in source
    assert "timelineSummaryEl.focus" not in source


def _summaries(tmp_path: Path, *lists: list[dict[str, str]]) -> Any:
    return _run(
        tmp_path,
        "let writes = 0;\n"
        "const timelineSummaryEl = { _text: 'Loading events...',\n"
        "  get textContent() { return this._text; },\n"
        "  set textContent(v) { this._text = v; writes += 1; } };\n"
        + _function("renderEventsSummary")
        + f"const texts = {json.dumps(list(lists))}.map(list => {{\n"
        "  renderEventsSummary(list);\n"
        "  return timelineSummaryEl.textContent;\n"
        "});\n"
        "emit(JSON.stringify({ texts, writes }));",
    )


@pytest.mark.parametrize(
    ("count", "text"),
    [
        (0, "No events recorded yet"),
        (1, "Latest 1 event, all tasks"),
        (2, "Latest 2 events, all tasks"),
        (25, "Latest 25 events, all tasks"),
    ],
)
def test_summary_wording(tmp_path: Path, count: int, text: str) -> None:
    out = _summaries(tmp_path, [{"agent_id": "worker-1"}] * count)
    assert out == {"texts": [text], "writes": 1}


def test_summary_is_written_only_when_its_text_changes(tmp_path: Path) -> None:
    one = [{"task_id": "a"}]
    out = _summaries(tmp_path, one, one, [{"task_id": "b"}], one * 2, [])
    assert out["writes"] == 3
    assert out["texts"][-2:] == ["Latest 2 events, all tasks", "No events recorded yet"]


@pytest.mark.parametrize("failure", ["status", "reject"])
def test_failed_poll_keeps_the_last_summary_and_list(tmp_path: Path, failure: str) -> None:
    refresh = _source().split("    async function refreshSystem() {")[1]
    refresh = "async function refreshSystem() {" + refresh.split("\n    }\n")[0] + "\n}\n"
    fail = (
        "Promise.reject(new Error('down'))"
        if failure == "reject"
        else "Promise.resolve({ ok: false })"
    )
    out = _run(
        tmp_path,
        "let knownAgents = [], knownEvents = [], activeTaskId = null, pollTimer = null;\n"
        "let failing = false; const online = [], rendered = [];\n"
        "const setSystemOnline = v => online.push(v);\n"
        "const renderAgents = () => {}, updateRoutingObservation = () => {};\n"
        "const renderEvents = list => rendered.push(list.length);\n"
        "const timelineSummaryEl = { textContent: 'Loading events...' };\n"
        f"const fetch = () => failing ? {fail}\n"
        "  : Promise.resolve({ ok: true, json: async () => [{}, {}] });\n"
        + _function("renderEventsSummary")
        + refresh
        + "(async () => {\n"
        "  await refreshSystem(); failing = true; await refreshSystem();\n"
        "  emit(JSON.stringify({ text: timelineSummaryEl.textContent, online, rendered }));\n"
        "})();",
    )
    assert out == {"text": "Latest 2 events, all tasks", "online": [True, False], "rendered": [2]}
