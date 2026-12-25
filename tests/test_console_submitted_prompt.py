"""Submitted prompt record and task association (Issue #291).

The console functions are cut out of ``index.html`` and run unchanged in a
JavaScript engine against stub DOM objects and a stub ``fetch``. This is not
browser, layout or assistive-technology evidence.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from tests.test_console_timestamps import INDEX, _function, _run


def _block(start_marker: str, end_marker: str) -> str:
    source = INDEX.read_text(encoding="utf-8")
    start = source.index(start_marker)
    return source[start : source.index(end_marker, start) + len(end_marker)]


def _async_function(name: str) -> str:
    return _block(f"    async function {name}(", "\n    }\n")


PROMPT_STUB = r"""
const submittedTaskEl = { style: {} }, submittedPreviewEl = {}, submittedFullEl = {};
const submittedDisclosureEl = { style: {}, open: true };
"""


def _shown(tmp_path: Path, prompt: str) -> Any:
    return _run(
        tmp_path,
        PROMPT_STUB
        + _function("showSubmittedPrompt")
        + f"showSubmittedPrompt({json.dumps(prompt)});\n"
        "emit(JSON.stringify({ preview: submittedPreviewEl.textContent,\n"
        "  full: submittedFullEl.textContent, open: submittedDisclosureEl.open,\n"
        "  disclosure: submittedDisclosureEl.style.display,\n"
        "  shown: submittedTaskEl.style.display }));",
    )


@pytest.mark.parametrize("prompt", ["Inspect worker health", "x" * 200, "a\nb\nc"])
def test_short_prompt_is_shown_whole_without_disclosure(tmp_path: Path, prompt: str) -> None:
    out = _shown(tmp_path, prompt)
    assert out == {
        "preview": prompt,
        "full": "",
        "open": False,
        "disclosure": "none",
        "shown": "block",
    }


@pytest.mark.parametrize("prompt", ["x" * 201, "one\ntwo\nthree\nfour", "<b>&</b> " * 40])
def test_long_prompt_keeps_the_full_text_behind_disclosure(tmp_path: Path, prompt: str) -> None:
    out = _shown(tmp_path, prompt)
    assert out["full"] == prompt
    assert out["preview"].endswith("…")
    assert len(out["preview"]) <= 201
    assert out["disclosure"] == "block"
    assert out["open"] is False


def test_preview_does_not_split_a_surrogate_pair(tmp_path: Path) -> None:
    assert _shown(tmp_path, "𝔘" * 300)["preview"] == "𝔘" * 200 + "…"


# Every DOM write lands in `writes`. A task switch during a request is modelled
# by changing activeTaskId inside the stub fetch or json().
POLL_STUB = r"""
const writes = [];
const sink = name => new Proxy({ style: {} }, {
  set(target, key, value) { writes.push(name); target[key] = value; return true; },
});
const resultContentEl = sink('result'), copyResultBtn = sink('copy');
const progressBarEl = { style: {} }, routingStatusEl = sink('status');
let activeTaskId = 'old', currentRoutingDecision = {}, currentTelemetryEnvelope = null;
let pollAttempts = 0, pollTimer = null, lastRawResultOutput = '';
const MAX_POLL_ATTEMPTS = 60;
const setTimeout = () => { writes.push('timer'); return 1; };
const stopResultPolling = () => writes.push('stop');
const renderInferenceMeta = () => writes.push('meta');
const clearInferenceMeta = () => writes.push('meta');
const updateRoutingObservation = () => writes.push('observation');
const renderRoutingPipeline = () => writes.push('pipeline');
const renderCollaborationLifecycle = () => writes.push('collab');
const hideCollaborationLifecycle = () => writes.push('collab');
const safeFormatResult = v => v;
const switchTask = () => { activeTaskId = 'new'; writes.length = 0; };
"""


def _stale(tmp_path: Path, function: str, fetch: str) -> Any:
    return _run(
        tmp_path,
        POLL_STUB
        + (
            ""
            if function == "fetchTaskCollaboration"
            else "const fetchTaskCollaboration = () => {};\n"
        )
        + f"const fetch = {fetch};\n"
        + _async_function(function)
        + f"{function}('old').then(() => emit(JSON.stringify(writes)));",
    )


def _json_after_switch(body: dict[str, Any]) -> str:
    return (
        f"async () => ({{ status: 200, ok: true, "
        f"json: async () => {{ switchTask(); return {json.dumps(body)}; }} }})"
    )


@pytest.mark.parametrize(
    "status", ["completed", "failed", "cancelled", "recovery_required", "working"]
)
def test_result_for_an_earlier_task_writes_nothing(tmp_path: Path, status: str) -> None:
    body = {"status": status, "output": "old output"}
    assert _stale(tmp_path, "pollTaskResult", _json_after_switch(body)) == []


@pytest.mark.parametrize("code", [404, 500])
def test_error_response_for_an_earlier_task_writes_nothing(tmp_path: Path, code: int) -> None:
    fetch = f"async () => {{ switchTask(); return {{ status: {code}, ok: false }}; }}"
    assert _stale(tmp_path, "pollTaskResult", fetch) == []


@pytest.mark.parametrize(
    ("status", "telemetry"),
    [("completed", True), ("failed", True), ("failed", False)],
)
def test_telemetry_for_an_earlier_task_writes_nothing(
    tmp_path: Path, status: str, telemetry: bool
) -> None:
    late = (
        "{ status: 200, ok: true, json: async () => { switchTask();"
        " return { inference_telemetry: {} }; } }"
        if telemetry
        else "(switchTask(), { status: 404, ok: false })"
    )
    fetch = (
        "async url => url.endsWith('/telemetry') ? "
        + late
        + f" : {{ status: 200, ok: true, json: async () => ({{ status: '{status}' }}) }}"
    )
    assert _stale(tmp_path, "pollTaskResult", fetch) == []


@pytest.mark.parametrize(
    ("function", "body"),
    [
        ("fetchRoutingDecision", {"selected_agent_id": "a"}),
        ("fetchTaskCollaboration", {"has_collaboration": True}),
    ],
)
def test_late_routing_and_collaboration_write_nothing(
    tmp_path: Path, function: str, body: dict[str, Any]
) -> None:
    assert _stale(tmp_path, function, _json_after_switch(body)) == []


SUBMIT_STUB = r"""
const el = () => ({ style: {} });
const taskForm = {}, submitError = el(), progressBarEl = el(), copyResultBtn = el();
const resultContentEl = el(), routingStatusEl = el();
const promptInput = { value: '  the new prompt  ', focus() {} };
let activeTaskId = 'old', lastRawResultOutput = 'old output', currentRoutingDecision = null;
let pollAttempts = 0, shown = null;
copyResultBtn.disabled = false;
const showActiveTask = (id, prompt) => { shown = [id, prompt]; };
const setFormSubmitting = () => {}, stopResultPolling = () => {}, clearInferenceMeta = () => {};
const hideCollaborationLifecycle = () => {}, renderRoutingUnavailable = () => {};
const updateRoutingObservation = () => {}, pollTaskResult = () => {};
const fetchRoutingDecision = async () => null;
"""


def _submit(tmp_path: Path, response: str) -> Any:
    return _run(
        tmp_path,
        SUBMIT_STUB
        + f"const fetch = async () => ({response});\n"
        + _block("    taskForm.onsubmit = ", "\n    };\n")
        + "taskForm.onsubmit({ preventDefault() {} }).then(() => emit(JSON.stringify(\n"
        "  { shown, activeTaskId, lastRawResultOutput, disabled: copyResultBtn.disabled })));",
    )


def _rejection(detail: dict[str, str]) -> str:
    body = {"detail": {"error": "capability_unavailable", "message": "none", **detail}}
    return f"{{ ok: false, json: async () => ({json.dumps(body)}) }}"


def test_accepted_submission_records_the_sent_prompt(tmp_path: Path) -> None:
    out = _submit(tmp_path, "{ ok: true, json: async () => ({ task_id: 'new' }) }")
    assert out["shown"] == ["new", "the new prompt"]


@pytest.mark.parametrize("task_id", ["rejected-id", None])
def test_rejected_submission_replaces_the_previous_task(
    tmp_path: Path, task_id: str | None
) -> None:
    out = _submit(tmp_path, _rejection({"task_id": task_id} if task_id else {}))
    assert out == {
        "shown": [task_id, "the new prompt"],
        "activeTaskId": task_id,
        "lastRawResultOutput": "",
        "disabled": True,
    }


def test_failed_submission_leaves_the_previous_task_and_prompt(tmp_path: Path) -> None:
    out = _submit(tmp_path, "{ ok: false, json: async () => ({ detail: 'down' }) }")
    assert out["shown"] is None
    assert out["activeTaskId"] == "old"


def test_prompt_record_precedes_routing_and_is_not_persisted() -> None:
    source = INDEX.read_text(encoding="utf-8")
    order = [
        source.index(f'id="{element}"')
        for element in (
            "submitted-task",
            "task-routing-pipeline",
            "collaboration-card",
            "result-box",
        )
    ]
    assert order == sorted(order)
    assert "localStorage" not in source
    assert "sessionStorage" not in source
