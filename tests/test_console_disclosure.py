"""Collaboration Lifecycle reading order and disclosure state (Issue #291).

The console functions are cut out of ``index.html`` and run unchanged in a
JavaScript engine. The DOM is a small stub in which assigning ``innerHTML``
builds new closed ``<details>`` and drops focus, as a browser does. This is not
browser, layout or assistive-technology evidence.
"""

from __future__ import annotations

import json
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import pytest

from tests.test_console_timestamps import INDEX, _esc, _function, _run

DOM_STUB = r"""
const unescapeHtml = s => s.replace(/&lt;/g, '<').replace(/&gt;/g, '>')
  .replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');
const attr = (tag, name) => {
  const m = new RegExp(`\\s${name}="([^"]*)"`).exec(tag);
  return m ? unescapeHtml(m[1]) : null;
};
const focusLog = [];
const document = { body: { id: 'body' }, activeElement: null };
document.activeElement = document.body;

function control(tag, details) {
  return {
    getAttribute: name => attr(tag, name),
    closest: () => details,
    focus(options) { focusLog.push(options); document.activeElement = this; },
  };
}

function parse(html) {
  const found = [];
  const re = /(<details\b[^>]*>)([\s\S]*?)<\/details>/g;
  let m;
  while ((m = re.exec(html)) !== null) {
    const openTag = m[1];
    const details = { open: false, getAttribute: name => attr(openTag, name) };
    details.controls = (m[2].match(/<summary\b[^>]*>|<a\s[^>]*>/g) || [])
      .map(tag => control(tag, details));
    details.querySelectorAll = () => details.controls;
    details.querySelector = () => details.controls[0];
    found.push(details);
  }
  return found;
}

const collabContentEl = {
  writes: 0,
  details: [],
  _html: '',
  get innerHTML() { return this._html; },
  set innerHTML(value) {
    if (this.contains(document.activeElement)) document.activeElement = document.body;
    this._html = value;
    this.details = parse(value);
    this.writes += 1;
  },
  querySelectorAll(selector) { return selector === '[data-ref-key]' ? [] : this.details; },
  contains(el) { return this.details.some(d => d.controls.includes(el)); },
};
const collaborationCardEl = { style: { display: 'none' } };

const byId = id => collabContentEl.details.find(d => d.getAttribute('data-child-id') === id);
const openIds = () => collabContentEl.details.filter(d => d.open).map(d => d.getAttribute('data-child-id'));
const focusedAt = () => {
  const el = document.activeElement;
  if (!collabContentEl.contains(el)) return el.id;
  const details = el.closest();
  return [details.getAttribute('data-child-id'), details.controls.indexOf(el)];
};
"""

FUNCTIONS = (
    "isSafeWebUrl",
    "safeFormatResult",
    "shortOutcome",
    "renderSourceEntry",
    "mapParentStatusBadge",
    "mapChildStatusBadge",
    "mapWaveResolutionBadge",
    "renderContributionDetail",
    "shortTaskId",
    "taskIdHtml",
    "captureTaskRefs",
    "restoreTaskRefs",
    "updateCollaborationContent",
    "renderCollaborationLifecycle",
    "hideCollaborationLifecycle",
)


def _scenario(tmp_path: Path, steps: str) -> Any:
    return _run(
        tmp_path,
        DOM_STUB
        + _esc()
        + "".join(_function(name) for name in FUNCTIONS)
        + "const out = {};\n"
        + steps
        + "emit(JSON.stringify(out));",
    )


def _data(
    *child_ids: str, status: str = "completed", parent: str = "working", **output: str
) -> str:
    return json.dumps(
        {
            "has_collaboration": True,
            "parent_task_id": "parent-1",
            "parent_status": parent,
            "continuation_version": 2,
            "barrier_policy": "WAIT_ALL",
            "wave_resolution": "SATISFIED",
            "children": [
                {"task_id": cid, "intent": f"Intent {cid}", "status": status} for cid in child_ids
            ],
            "contributions": [
                {
                    "child_task_id": cid,
                    "status": status,
                    "required_capability": "analysis",
                    "result_output": output.get(cid.replace("-", "_"), f"Report {cid}"),
                }
                for cid in child_ids
            ],
        }
    )


LINKS = "See https://example.test/a and https://example.test/b"


def test_repeated_identical_polls_do_not_rewrite(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"const data = {_data('c-1', 'c-2')};\n"
        "renderCollaborationLifecycle(data);\n"
        "byId('c-1').open = true;\n"
        "byId('c-1').controls[0].focus();\n"
        "const node = byId('c-1');\n"
        "for (let i = 0; i < 5; i++) renderCollaborationLifecycle(data);\n"
        "out.writes = collabContentEl.writes;\n"
        "out.sameNode = byId('c-1') === node;\n"
        "out.open = openIds();\n"
        "out.focus = focusedAt();\n"
        "out.focusCalls = focusLog.length;\n",
    )
    assert out == {
        "writes": 1,
        "sameNode": True,
        "open": ["c-1"],
        "focus": ["c-1", 0],
        "focusCalls": 1,
    }


def test_multiple_open_contributions_survive_a_changed_render(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1', 'c-2', 'c-3')});\n"
        "byId('c-1').open = true;\n"
        "byId('c-3').open = true;\n"
        f"renderCollaborationLifecycle({_data('c-1', 'c-2', 'c-3', parent='resumable')});\n"
        "out.writes = collabContentEl.writes;\n"
        "out.open = openIds();\n"
        "out.focus = focusedAt();\n"
        "out.focusCalls = focusLog.length;\n",
    )
    assert out == {"writes": 2, "open": ["c-1", "c-3"], "focus": "body", "focusCalls": 0}


def test_state_follows_child_id_when_the_list_is_reordered_and_grows(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1', 'c-2')});\n"
        "byId('c-2').open = true;\n"
        "byId('c-2').controls[0].focus();\n"
        f"renderCollaborationLifecycle({_data('c-0', 'c-2', 'c-1')});\n"
        "out.open = openIds();\n"
        "out.focus = focusedAt();\n"
        "out.preventScroll = focusLog[focusLog.length - 1];\n",
    )
    assert out == {"open": ["c-2"], "focus": ["c-2", 0], "preventScroll": {"preventScroll": True}}


def test_focused_link_is_restored(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1', c_1=LINKS)});\n"
        "byId('c-1').open = true;\n"
        "byId('c-1').controls[2].focus();\n"
        f"renderCollaborationLifecycle({_data('c-1', parent='completed', c_1=LINKS)});\n"
        "out.href = document.activeElement.getAttribute('href');\n"
        f"renderCollaborationLifecycle({_data('c-1', c_1='No links now')});\n"
        "out.fallback = focusedAt();\n",
    )
    assert out == {"href": "https://example.test/b", "fallback": ["c-1", 0]}


def test_removed_contribution_does_not_move_focus_or_state_elsewhere(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1', 'c-2')});\n"
        "byId('c-1').open = true;\n"
        "byId('c-1').controls[0].focus();\n"
        f"renderCollaborationLifecycle({_data('c-2')});\n"
        "out.open = openIds();\n"
        "out.focus = focusedAt();\n"
        f"renderCollaborationLifecycle({_data('c-1', 'c-2')});\n"
        "out.reappeared = openIds();\n",
    )
    assert out == {"open": [], "focus": "body", "reappeared": []}


def test_focus_outside_the_card_is_never_taken(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1')});\n"
        "byId('c-1').open = true;\n"
        "document.activeElement = { id: 'prompt' };\n"
        f"renderCollaborationLifecycle({_data('c-1', parent='completed')});\n"
        "out.focus = focusedAt();\n"
        "out.focusCalls = focusLog.length;\n",
    )
    assert out == {"focus": "prompt", "focusCalls": 0}


@pytest.mark.parametrize("parent", ["completed", "failed", "cancelled", "recovery_required"])
def test_terminal_transition_keeps_state_and_then_stays_still(tmp_path: Path, parent: str) -> None:
    out = _scenario(
        tmp_path,
        f"renderCollaborationLifecycle({_data('c-1')});\n"
        "byId('c-1').open = true;\n"
        "byId('c-1').controls[0].focus();\n"
        f"const terminal = {_data('c-1', parent=parent)};\n"
        "renderCollaborationLifecycle(terminal);\n"
        "renderCollaborationLifecycle(terminal);\n"
        "out.writes = collabContentEl.writes;\n"
        "out.open = openIds();\n"
        "out.focus = focusedAt();\n",
    )
    assert out == {"writes": 2, "open": ["c-1"], "focus": ["c-1", 0]}


def test_hiding_the_card_resets_state_for_the_next_task(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"const data = {_data('c-1')};\n"
        "renderCollaborationLifecycle(data);\n"
        "byId('c-1').open = true;\n"
        "hideCollaborationLifecycle();\n"
        "out.hidden = [collaborationCardEl.style.display, collabContentEl.innerHTML];\n"
        "renderCollaborationLifecycle(data);\n"
        "out.shown = [collaborationCardEl.style.display, byId('c-1') !== undefined];\n"
        "out.open = openIds();\n",
    )
    assert out == {"hidden": ["none", ""], "shown": ["block", True], "open": []}


class _Outline(HTMLParser):
    """Records each element with an id and the ids of the elements around it."""

    VOID = frozenset({"br", "hr", "img", "input", "link", "meta"})

    def __init__(self) -> None:
        super().__init__()
        self._open: list[tuple[str, str | None]] = []
        self.ids: list[str] = []
        self.ancestors: dict[str, list[str]] = {}
        self.tags: dict[str, str] = {}
        self.styles: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        element_id = values.get("id")
        if element_id:
            self.ids.append(element_id)
            self.ancestors[element_id] = [i for _, i in self._open if i]
            self.tags[element_id] = tag
            self.styles[element_id] = values.get("style") or ""
        if tag not in self.VOID:
            self._open.append((tag, element_id))

    def handle_endtag(self, tag: str) -> None:
        for index in range(len(self._open) - 1, -1, -1):
            if self._open[index][0] == tag:
                del self._open[index:]
                return


def _outline() -> _Outline:
    outline = _Outline()
    outline.feed(INDEX.read_text(encoding="utf-8"))
    return outline


def test_lifecycle_reads_after_the_routing_summary_and_before_the_result() -> None:
    outline = _outline()
    order = [
        "results-heading",
        "task-routing-status",
        "task-routing-pipeline",
        "task-inference-meta",
        "collaboration-card",
        "result-content",
        "copy-result-btn",
        "agents-heading",
    ]
    assert [i for i in outline.ids if i in order] == order
    # One results section holds all three, and the lifecycle is not inside the
    # status block or the scrolling result box.
    enclosing = outline.ancestors["collaboration-card"]
    assert enclosing == outline.ancestors["result-box"]
    assert outline.ids.count("collaboration-card") == 1


def test_lifecycle_stays_hidden_until_collaboration_exists() -> None:
    outline = _outline()
    assert "display: none" in outline.styles["collaboration-card"]
    assert outline.tags["collab-heading"] == "h3"


def test_a_task_without_collaboration_leaves_the_card_hidden(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        "renderCollaborationLifecycle({ has_collaboration: false });\n"
        "out.state = [collaborationCardEl.style.display, collabContentEl.innerHTML];\n",
    )
    assert out == {"state": ["none", ""]}


def test_long_child_intents_wrap_instead_of_overflowing_the_card() -> None:
    html = INDEX.read_text(encoding="utf-8")
    rule = html.split(".collab-child-intent {")[1].split("}")[0]
    assert "overflow-wrap: anywhere" in rule
    assert "nowrap" not in rule
    assert "min-width: 0" in html.split(".collab-child-left > div {")[1].split("}")[0]
