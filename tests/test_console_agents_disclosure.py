"""Available Agents progressive disclosure (Issue #291).

The console functions are cut out of ``index.html`` and run unchanged in a
JavaScript engine against a stub DOM in which moving or removing a node drops
focus, as a browser does. Opening, closing and keyboard operation are native
``<details>`` behaviour. This is not browser, layout or assistive-technology
evidence.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tests.test_console_timestamps import INDEX, _esc, _function, _run

DOM_STUB = r"""
let writes = 0, moves = 0;
const document = { activeElement: null };
const body = { tag: 'body' };
document.activeElement = body;

class Node {
  constructor(tag) {
    this.tag = tag; this.children = []; this.parent = null;
    this.attrs = {}; this.open = false; this._html = '';
  }
  get innerHTML() { return this._html; }
  set innerHTML(value) {
    for (const child of [...this.children]) child.remove();
    this._html = value; writes += 1;
  }
  setAttribute(name, value) { this.attrs[name] = value; }
  contains(node) {
    for (let n = node; n; n = n.parent) if (n === this) return true;
    return false;
  }
  remove() {
    if (!this.parent) return;
    if (this.contains(document.activeElement)) document.activeElement = body;
    this.parent.children.splice(this.parent.children.indexOf(this), 1);
    this.parent = null;
  }
  append(...nodes) { for (const n of nodes) this.insertBefore(n, null); }
  insertBefore(node, ref) {
    if (node.parent) moves += 1;
    node.remove();
    const at = ref ? this.children.indexOf(ref) : this.children.length;
    this.children.splice(at, 0, node);
    node.parent = this;
  }
  focus() { document.activeElement = this; }
  querySelectorAll() { return []; }
}
document.createElement = tag => new Node(tag);

const agentsContainer = new Node('div');
const placeholder = new Node('div');
agentsContainer.append(placeholder);
const agentCards = new Map();
let agentsEmptyShown = false;

// card -> [compact, details -> [toggle, body]]
const cards = () => agentsContainer.children.map(card => {
  const [compact, details] = card.children;
  const [toggle, detailsBody] = details.children;
  return { card, compact, details, toggle, body: detailsBody };
});
"""

FUNCTIONS = (
    "friendlyAgentName",
    "parseInferenceProviders",
    "shortTaskId",
    "taskIdHtml",
    "captureTaskRefs",
    "restoreTaskRefs",
    "renderAgents",
    "createAgentCard",
    "updateAgentCards",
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


def _agent(agent_id: str, **fields: Any) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "agent_type": "worker",
        "capabilities": ["general"],
        "providers": {"inference_provider": "ollama,cloudflare"},
        "state": "idle",
        "detail": "Ready",
        **fields,
    }


def _render(*agents: dict[str, Any]) -> str:
    return f"renderAgents({json.dumps(list(agents))});\n"


def test_summary_is_compact_and_diagnostics_are_behind_the_disclosure(tmp_path: Path) -> None:
    agent = _agent("worker-1", task_id="task-abc", research_executor="tavily")
    out = _scenario(
        tmp_path,
        _render(agent) + "const [c] = cards();\n"
        "out.compact = c.compact.innerHTML; out.body = c.body.innerHTML;\n"
        "out.tags = [c.details.tag, c.toggle.tag, c.details.open];\n"
        "out.text = c.toggle.textContent; out.label = c.toggle.attrs['aria-label'];\n"
        "out.count = agentsContainer.children.length;\n",
    )
    for shown in ("General Worker", ">idle<", ">general<"):
        assert shown in out["compact"]
    for hidden in ("worker-1", "ollama", "tavily", "task-abc", "Ready"):
        assert hidden not in out["compact"]
    for kept in (
        "Agent ID: worker-1",
        "Retrieval: tavily",
        "ollama",
        "cloudflare",
        "Last reported task: <span",
        '<code class="task-id-full">task-abc</code>',
        "Last reported detail: Ready",
    ):
        assert kept in out["body"]
    assert out["tags"] == ["details", "summary", False]
    assert out["text"] == "Details"
    assert out["label"] == "Details for General Worker, worker-1"
    assert out["count"] == 1  # the loading placeholder is gone


def test_missing_values_are_not_invented(tmp_path: Path) -> None:
    bare = [{"agent_id": "worker-1"}, _agent("worker-2", state="  ", detail="")]
    out = _scenario(
        tmp_path,
        _render(*bare) + "out.cards = cards().map(c => [c.compact.innerHTML, c.body.innerHTML]);\n",
    )
    for compact, body in out["cards"]:
        assert 'class="state-pill unknown">unknown<' in compact
        assert "idle" not in compact
        assert "Last reported detail: Not reported" in body
        assert "Waiting for work" not in body
    assert "No capabilities reported" in out["cards"][0][0]


def test_agent_text_is_escaped(tmp_path: Path) -> None:
    hostile = "<img src=x>"
    agent = _agent(
        hostile,
        agent_type="",
        state=hostile,
        detail=hostile,
        task_id=hostile,
        capabilities=[hostile],
        providers={"inference_provider": hostile, "research_executor": hostile},
    )
    out = _scenario(
        tmp_path,
        _render(agent)
        + "const [c] = cards(); out.html = c.compact.innerHTML + c.body.innerHTML;\n",
    )
    assert "<img" not in out["html"]


def test_identical_polls_touch_nothing(tmp_path: Path) -> None:
    render = _render(_agent("a"), _agent("b"))
    out = _scenario(
        tmp_path,
        render
        + "const before = writes; cards()[1].details.open = true; cards()[1].toggle.focus();\n"
        + render * 5
        + "out.writes = writes - before; out.moves = moves;\n"
        "out.open = cards().map(c => c.details.open);\n"
        "out.focused = document.activeElement === cards()[1].toggle;\n",
    )
    assert out == {"writes": 0, "moves": 0, "open": [False, True], "focused": True}


def test_state_change_keeps_disclosure_and_focus(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        _render(_agent("a"), _agent("b"))
        + "const [a, b] = cards(); b.details.open = true; b.toggle.focus(); const before = writes;\n"
        + _render(_agent("a"), _agent("b", state="working", detail="Busy"))
        + "out.writes = writes - before; out.moves = moves;\n"
        "out.same = cards()[1].details === b.details && cards()[0].card === a.card;\n"
        "out.open = b.details.open; out.focused = document.activeElement === b.toggle;\n"
        "out.state = b.compact.innerHTML.includes('>working<');\n"
        "out.detail = b.body.innerHTML.includes('Busy');\n",
    )
    assert out == {
        "writes": 2,
        "moves": 0,
        "same": True,
        "open": True,
        "focused": True,
        "state": True,
        "detail": True,
    }


def test_agents_joining_and_leaving_do_not_disturb_the_others(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        _render(_agent("b"), _agent("d"))
        + "const d = cards()[1]; d.details.open = true; d.toggle.focus();\n"
        + _render(_agent("a"), _agent("b"), _agent("c"), _agent("d"))
        + _render(_agent("c"), _agent("d"))
        + "out.ids = cards().map(c => c.toggle.attrs['aria-label'].split(', ')[1]);\n"
        "out.moves = moves; out.open = cards().map(c => c.details.open);\n"
        "out.focused = document.activeElement === d.toggle;\n",
    )
    assert out == {"ids": ["c", "d"], "moves": 0, "open": [False, True], "focused": True}


def test_server_reorder_restores_focus(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        _render(_agent("a"), _agent("b"))
        + "const b = cards()[1]; b.details.open = true; b.toggle.focus();\n"
        + _render(_agent("b"), _agent("a"))
        + "out.first = cards()[0].card === b.card; out.open = b.details.open;\n"
        "out.focused = document.activeElement === b.toggle;\n",
    )
    assert out == {"first": True, "open": True, "focused": True}


def test_focus_is_not_taken_when_it_is_elsewhere_or_its_agent_leaves(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        "const prompt = new Node('textarea'); prompt.focus();\n"
        + _render(_agent("a"), _agent("b"))
        + _render(_agent("b"), _agent("a"))
        + "out.prompt = document.activeElement === prompt;\n"
        "cards()[0].toggle.focus();\n"
        + _render(_agent("a"))
        + "out.body = document.activeElement === body;\n",
    )
    assert out == {"prompt": True, "body": True}


def test_empty_list_is_written_once_and_agents_return_closed(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        _render(_agent("a"))
        + "cards()[0].details.open = true;\n"
        + _render()
        + "const before = writes;\n"
        + _render()
        + "out.writes = writes - before; out.empty = agentsContainer.innerHTML;\n"
        + _render(_agent("a"))
        + "out.open = cards().map(c => c.details.open);\n",
    )
    assert out["writes"] == 0
    assert "No agents currently registered." in out["empty"]
    assert out["open"] == [False]


def test_records_without_an_id_are_all_shown(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        _render({"state": "idle"}, {"state": "error"}) + "out.count = cards().length;\n",
    )
    assert out == {"count": 2}


def test_console_script_holds_the_state_the_stub_declares() -> None:
    source = INDEX.read_text(encoding="utf-8")
    assert "const agentCards = new Map();" in source
    assert "let agentsEmptyShown = false;" in source


def test_withheld_detail_is_not_described_as_unreported(tmp_path: Path) -> None:
    """The public demonstration omits ``detail``; the card says it is withheld."""
    agent = _agent("worker-1")
    del agent["detail"]
    out = _scenario(
        tmp_path,
        "agentsContainer.dataset = { publicDemo: 'true' };\n"
        + _render(agent)
        + "out.body = cards()[0].body.innerHTML;\n",
    )
    assert "Last reported detail: Not shown in the public demonstration" in out["body"]
    assert "Not reported" not in out["body"]
