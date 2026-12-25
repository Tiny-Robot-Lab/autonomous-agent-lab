"""Task ID readability and copy access (Issue #291).

The console functions are cut out of ``index.html`` and run unchanged in a
JavaScript engine against stub DOM objects. The clipboard, selection and focus
are stubs, so this is not browser, clipboard or assistive-technology evidence.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from tests.test_console_timestamps import INDEX, _esc, _function, _run

PARENT = "7f3c2a10-5b6d-4e8f-9a01-23456789abcd"
# Real child IDs share the "task-analysis-" prefix; these also share 8 UUID digits.
CHILD_A = "task-analysis-1111aaaa-0000-4000-8000-00000000aaaa"
CHILD_B = "task-analysis-1111aaaa-0000-4000-8000-00000000bbbb"


def _scenario(tmp_path: Path, functions: tuple[str, ...], script: str) -> Any:
    return _run(tmp_path, _esc() + "".join(_function(name) for name in functions) + script)


@pytest.mark.parametrize(
    ("full", "short"),
    [
        (PARENT, "7f3c2a10…abcd"),
        (CHILD_A, "task-analysis-1111aaaa…aaaa"),
        (CHILD_B, "task-analysis-1111aaaa…bbbb"),
        ("an-unrecognised-identifier-format", "an-unrec…r-format"),
        ("task-abc", "task-abc"),
        ("x" * 20, "x" * 20),
    ],
)
def test_short_form(tmp_path: Path, full: str, short: str) -> None:
    out = _scenario(
        tmp_path, ("shortTaskId",), f"emit(JSON.stringify(shortTaskId({json.dumps(full)})));"
    )
    assert out == short


def _html(tmp_path: Path, task_id: object, where: str = "child task") -> str:
    return _scenario(
        tmp_path,
        ("shortTaskId", "taskIdHtml"),
        f"emit(JSON.stringify(taskIdHtml({json.dumps(task_id)}, {json.dumps(where)}, 'k')));",
    )


def test_full_value_is_selectable_text_with_distinct_labels(tmp_path: Path) -> None:
    html = _html(tmp_path, CHILD_A)
    assert f'<code class="task-id-full">{CHILD_A}</code>' in html
    assert f'aria-label="Task ID {CHILD_A}, child task"' in html
    assert f'aria-label="Copy task ID {CHILD_A}, child task"' in html
    assert ">task-analysis-1111aaaa…aaaa</summary>" in html
    assert '<button type="button"' in html
    assert _html(tmp_path, CHILD_B) != html


def test_short_id_needs_no_disclosure(tmp_path: Path) -> None:
    html = _html(tmp_path, "task-abc")
    assert "<details>" not in html
    assert '<code class="task-id-full">task-abc</code>' in html


@pytest.mark.parametrize("missing", [None, "", "   "])
def test_missing_id_renders_nothing(tmp_path: Path, missing: str | None) -> None:
    assert _html(tmp_path, missing) == ""


def test_hostile_id_is_escaped_everywhere(tmp_path: Path) -> None:
    html = _html(tmp_path, '"><img src=x onerror=alert(1)>')
    assert "<img" not in html
    assert '"><' not in html.replace('="k"><', "").replace('="task-id-full">', "")
    assert re.findall(r"<(\w+)", html) == ["span", "details", "summary", "code", "button"]


COPY_STUB = r"""
const log = [];
let selected = null, timers = [];
const setTimeout = fn => timers.push(fn), clearTimeout = () => {};
const copyStatusEl = { textContent: '' };
const full = { textContent: FULL, isConnected: true };
const details = { open: false };
const ref = { querySelector: s => s === '.task-id-full' ? full : details };
const button = { textContent: 'Copy', closest: () => ref };
const document = {
  createRange: () => ({ selectNodeContents(node) { this.node = node; } }),
  getSelection: () => ({
    removeAllRanges() { selected = null; },
    addRange(range) { selected = range.node.textContent; },
  }),
  execCommand: name => { log.push([name, selected]); return EXEC; },
};
"""


def _copy(tmp_path: Path, navigator: str, exec_result: str = "true", before: str = "") -> Any:
    return _scenario(
        tmp_path,
        ("selectContents",),
        f"const FULL = {json.dumps(CHILD_A)};\n"
        + COPY_STUB.replace("return EXEC;", f"return {exec_result};")
        + f"const navigator = {navigator};\n"
        + "async "
        + _function_async("copyTaskId")
        + before
        + "copyTaskId(button).then(() => {\n"
        "  const shown = [button.textContent, copyStatusEl.textContent];\n"
        "  timers.forEach(fn => fn());\n"
        "  emit(JSON.stringify({ shown, log, selected, open: details.open,\n"
        "    after: [button.textContent, copyStatusEl.textContent] }));\n"
        "});",
    )


def _function_async(name: str) -> str:
    source = INDEX.read_text(encoding="utf-8")
    start = source.index(f"    async function {name}(")
    body = source[start : source.index("\n    }\n", start) + len("\n    }\n")]
    return body.replace("    async ", "", 1)


def test_clipboard_receives_the_full_value(tmp_path: Path) -> None:
    out = _copy(tmp_path, "{ clipboard: { writeText: async v => { log.push(['write', v]); } } }")
    assert out["log"] == [["write", CHILD_A]]
    assert out["shown"] == ["Copied", "Task ID copied."]
    assert out["after"] == ["Copy", ""]
    assert out["open"] is False


@pytest.mark.parametrize(
    "navigator",
    ["{}", "{ clipboard: { writeText: () => Promise.reject(new Error('denied')) } }"],
)
def test_fallback_selects_and_copies_the_full_value(tmp_path: Path, navigator: str) -> None:
    out = _copy(tmp_path, navigator)
    assert out["log"] == [["copy", CHILD_A]]
    assert out["shown"][0] == "Copied"
    assert out["open"] is True


@pytest.mark.parametrize("exec_result", ["false", "(() => { throw new Error('no'); })()"])
def test_failed_fallback_says_so_and_leaves_the_value_selected(
    tmp_path: Path, exec_result: str
) -> None:
    out = _copy(tmp_path, "{}", exec_result)
    assert out["shown"][0] == "Not copied"
    assert "Select the full task ID" in out["shown"][1]
    assert out["selected"] == CHILD_A


def test_fallback_never_claims_success_for_a_replaced_reference(tmp_path: Path) -> None:
    out = _copy(tmp_path, "{}", before="full.isConnected = false;\n")
    assert out["shown"][0] == "Not copied"
    assert out["log"] == []


# A container whose rewrite builds new nodes and drops focus, as a browser does.
POLL_STUB = r"""
const body = { tag: 'body' };
let writes = 0, selection = { isCollapsed: true };
const document = {
  activeElement: body,
  createRange: () => ({ selectNodeContents(node) { this.node = node; } }),
  getSelection: () => selection,
};
selection.removeAllRanges = () => { selection.isCollapsed = true; };
selection.addRange = range => { selection.isCollapsed = false; selection.anchorNode = range.node; };
const unescapeHtml = s => s.replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');

function parseRef(key, markup) {
  const control = cls => ({
    getAttribute: () => cls,
    closest: () => null,
    focus() { document.activeElement = this; },
  });
  const full = { textContent: /task-id-full">([^<]*)</.exec(markup)[1] };
  const summary = control(null), button = control('task-ref-copy');
  const details = markup.includes('<details>') ? { open: false } : null;
  const parts = { details, summary: details && summary, button, '.task-id-full': full };
  return {
    getAttribute: () => unescapeHtml(key),
    querySelector: s => parts[s],
    contains: node => [full, summary, button].includes(node),
  };
}

const eventsContainer = {
  refs: [],
  set innerHTML(html) {
    if (this.refs.some(r => r.contains(document.activeElement))) document.activeElement = body;
    if (!selection.isCollapsed) selection.isCollapsed = true;
    this.refs = html.split('class="task-ref" data-ref-key="').slice(1).map(part => {
      const end = part.indexOf('"');
      return parseRef(part.slice(0, end), part.slice(end));
    });
    writes += 1;
  },
  querySelectorAll() { return this.refs; },
  focus() { document.activeElement = this; },
};
const parseToolTelemetry = () => null, parseFallbackTransition = () => null;
const friendlyAgentName = id => id;
const formatTime = v => v;
"""

POLL_FUNCTIONS = (
    "shortTaskId",
    "taskIdHtml",
    "selectContents",
    "captureTaskRefs",
    "restoreTaskRefs",
    "updateEventsContent",
    "renderEvents",
)


def _event(task_id: str, at: str, detail: str = "Working") -> dict[str, str]:
    return {
        "agent_id": "worker-1",
        "state": "working",
        "occurred_at": at,
        "detail": detail,
        "task_id": task_id,
    }


def _render(*events: dict[str, str]) -> str:
    return f"renderEvents({json.dumps(list(events))});\n"


def _polls(tmp_path: Path, steps: str) -> Any:
    return _scenario(tmp_path, POLL_FUNCTIONS, POLL_STUB + steps)


OLD = _event(CHILD_A, "t1")
OTHER = _event(CHILD_B, "t2")
NEW = _event(PARENT, "t3")


def test_identical_polls_do_not_rewrite_the_timeline(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render(OLD) * 4
        + "eventsContainer.refs[0].querySelector('button').focus();\n"
        + _render(OLD)
        + "emit(JSON.stringify([writes, document.activeElement ==="
        " eventsContainer.refs[0].querySelector('button')]));",
    )
    assert out == [1, True]


@pytest.mark.parametrize("part", ["summary", "button"])
def test_focus_and_open_state_follow_the_event_across_a_new_one(tmp_path: Path, part: str) -> None:
    out = _polls(
        tmp_path,
        _render(OTHER, OLD) + "const before = eventsContainer.refs[1];\n"
        "before.querySelector('details').open = true;\n"
        f"before.querySelector('{part}').focus();\n"
        + _render(NEW, OTHER, OLD)
        + "const refs = eventsContainer.refs;\n"
        "emit(JSON.stringify({\n"
        f"  focused: document.activeElement === refs[2].querySelector('{part}'),\n"
        "  open: refs.map(r => r.querySelector('details').open),\n"
        "}));",
    )
    assert out == {"focused": True, "open": [False, False, True]}


def test_identical_events_keep_separate_references(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render(OLD, OLD)
        + "emit(JSON.stringify(eventsContainer.refs.map(r => r.getAttribute())));",
    )
    assert len(set(out)) == 2


def test_selected_full_value_survives_a_changed_poll(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render(OLD)
        + "selectContents(eventsContainer.refs[0].querySelector('.task-id-full'));\n"
        + _render(NEW, OLD)
        + "emit(JSON.stringify([selection.isCollapsed, selection.anchorNode.textContent]));",
    )
    assert out == [False, CHILD_A]


def test_focus_stays_at_the_list_when_the_event_leaves_it(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render(OLD)
        + "eventsContainer.refs[0].querySelector('button').focus();\n"
        + _render(NEW)
        + "emit(JSON.stringify(document.activeElement === eventsContainer));",
    )
    assert out is True


def test_focus_outside_the_timeline_is_not_taken(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render(OLD)
        + "const prompt = {}; document.activeElement = prompt;\n"
        + _render(NEW)
        + "emit(JSON.stringify(document.activeElement === prompt));",
    )
    assert out is True


def test_event_without_a_task_id_gets_no_reference(tmp_path: Path) -> None:
    out = _polls(
        tmp_path,
        _render({"agent_id": "worker-1", "state": "idle"})
        + "emit(JSON.stringify(eventsContainer.refs.length));",
    )
    assert out == 0


@pytest.mark.parametrize("part", ["summary", "button"])
def test_lifecycle_rewrite_keeps_parent_and_child_references(tmp_path: Path, part: str) -> None:
    out = _scenario(
        tmp_path,
        (*POLL_FUNCTIONS, "updateCollaborationContent"),
        POLL_STUB + "const collabContentEl = Object.create(eventsContainer);\n"
        "collabContentEl.refs = [];\n"
        "collabContentEl.querySelectorAll = function (s) {\n"
        "  return s === '[data-ref-key]' ? this.refs : [];\n"
        "};\n"
        "collabContentEl.contains = function (n) { return this.refs.some(r => r.contains(n)); };\n"
        f"const parent = taskIdHtml({json.dumps(PARENT)}, 'parent task', 'parent:p');\n"
        f"const child = taskIdHtml({json.dumps(CHILD_A)}, 'child task', 'child:a');\n"
        "updateCollaborationContent(parent + child);\n"
        "collabContentEl.refs[1].querySelector('details').open = true;\n"
        f"collabContentEl.refs[1].querySelector('{part}').focus();\n"
        "updateCollaborationContent(parent + child + ' changed');\n"
        "emit(JSON.stringify([\n"
        f"  document.activeElement === collabContentEl.refs[1].querySelector('{part}'),\n"
        "  collabContentEl.refs.map(r => r.querySelector('details').open),\n"
        "]));",
    )
    assert out == [True, [False, True]]


@pytest.mark.parametrize(("next_task", "focused"), [(CHILD_A, "button"), (CHILD_B, "toggle")])
def test_agent_detail_rewrite_keeps_focus_only_on_the_same_task(
    tmp_path: Path, next_task: str, focused: str
) -> None:
    # A new task must not leave focus on a button that now copies a different ID.
    out = _scenario(
        tmp_path,
        (*POLL_FUNCTIONS, "updateAgentCards"),
        POLL_STUB + "const entry = { body: eventsContainer, compact: {}, card: {},\n"
        "  toggle: { setAttribute() {}, focus() { document.activeElement = this; } } };\n"
        "const agentCards = new Map([['k', entry]]);\n"
        "const agentsContainer = { children: [entry.card], contains: () => false };\n"
        "const view = (id, detail) => ({ key: 'k', label: 'l', compactHtml: 'c',\n"
        "  detailsHtml: detail + taskIdHtml(id, 'agent', `agent:${id}`) });\n"
        f"updateAgentCards([view({json.dumps(CHILD_A)}, 'one')]);\n"
        "eventsContainer.refs[0].querySelector('button').focus();\n"
        f"updateAgentCards([view({json.dumps(next_task)}, 'two')]);\n"
        "emit(JSON.stringify(document.activeElement === entry.toggle ? 'toggle'\n"
        "  : document.activeElement === eventsContainer.refs[0].querySelector('button')\n"
        "    ? 'button' : 'lost'));",
    )
    assert out == focused


def test_every_surface_uses_the_shared_reference() -> None:
    source = INDEX.read_text(encoding="utf-8")
    assert source.count("taskIdHtml(") == 6  # definition and five surfaces
    assert "slice(0, 8))}..." not in source
    assert '<div id="events" class="timeline-list" tabindex="-1">' in source
    assert re.search(r'<div id="copy-status" class="sr-only" role="status">', source)
