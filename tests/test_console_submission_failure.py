"""A new submission must not abandon the task already on the card.

The submission handler, result polling, collaboration fetch and system refresh
are cut out of ``index.html`` and run unchanged, together, in a JavaScript
engine. The DOM, ``fetch`` and timers are stubs, so this is not browser or
real-backend evidence.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from tests.test_console_submitted_prompt import _async_function, _block
from tests.test_console_timestamps import _esc, _function, _run

HARNESS = r"""
const el = () => ({ style: {}, innerHTML: '', textContent: '' });
const taskForm = {}, submitError = el(), progressBarEl = el(), copyResultBtn = el();
const resultContentEl = el(), routingStatusEl = el(), taskInferenceMetaEl = el();
const collaborationCardEl = el(), collabContentEl = el(), routingPipelineEl = el();
const pipelineStepperEl = el(), routingRationaleEl = el(), routingDiagContentEl = el();
const submitBtn = el(), submitBtnText = el(), clearPromptBtn = el();
const promptInput = { value: 'prompt A', focus() {} };

let activeTaskId = null, currentRoutingDecision = null, currentTelemetryEnvelope = null;
let pollTimer = null, pollAttempts = 0, lastRawResultOutput = '';
let knownAgents = [], knownEvents = [], shown = null;
const MAX_POLL_ATTEMPTS = 60;

const friendlyAgentName = id => id;
const showActiveTask = (id, prompt) => { shown = [id, prompt]; };
const safeFormatResult = v => v;
const renderRoutingPipeline = () => {};
const renderInferenceMeta = () => { taskInferenceMetaEl.style.display = 'flex'; };
const renderCollaborationLifecycle = data => {
  collabContentEl.innerHTML = data.owner;
  collaborationCardEl.style.display = 'block';
};
const setSystemOnline = () => {}, renderAgents = () => {};
const renderEventsSummary = () => {}, renderEvents = () => {};

// Timers run only when the test fires them.
const timers = new Map();
let nextTimer = 1;
const setTimeout = fn => { timers.set(nextTimer, fn); return nextTimer++; };
const clearTimeout = id => { timers.delete(id); };
const settle = async () => { for (let i = 0; i < 100; i++) await null; };
const firePolls = async () => {
  const due = [...timers.values()];
  timers.clear();
  due.forEach(fn => fn());
  await settle();
};

const reply = (status, body) => ({
  status, ok: status >= 200 && status < 300, json: async () => body,
});
const results = { A: 'working', B: 'working' }, polled = [];
let post = async () => reply(200, { task_id: 'A' });
let resultGate = null;
const fetch = async url => {
  if (url === '/api/tasks') return post();
  if (url === '/api/agents' || url.startsWith('/api/events')) return reply(200, []);
  const [, , , id, kind] = url.split('/');
  if (kind === 'routing') return reply(200, { selected_agent_id: `agent-${id}` });
  if (kind === 'collaboration') return reply(200, { has_collaboration: true, owner: id });
  if (kind === 'telemetry') return reply(200, { inference_telemetry: {} });
  polled.push(id);
  if (resultGate) await resultGate;
  if (typeof results[id] === 'number') return reply(results[id], {});
  return reply(200, { status: results[id], output: `output ${id}` });
};

const submit = async prompt => {
  promptInput.value = prompt;
  const done = taskForm.onsubmit({ preventDefault() {} });
  await settle();
  return done;
};
const view = () => ({
  activeTaskId, shown, status: routingStatusEl.innerHTML,
  progress: progressBarEl.style.display, result: resultContentEl.innerHTML,
  collab: [collaborationCardEl.style.display, collabContentEl.innerHTML],
  meta: taskInferenceMetaEl.style.display, copy: lastRawResultOutput,
  copyDisabled: copyResultBtn.disabled, timers: timers.size, attempts: pollAttempts,
});
const error = () => [submitError.style.display, submitError.textContent];
"""

NETWORK_ERROR = "async () => { throw new TypeError('Failed to fetch'); }"
SERVER_ERROR = "async () => reply(500, { detail: 'Internal error' })"
# A 503 is a capability rejection only when the body says so.
PLAIN_503 = "async () => reply(503, { detail: 'Service unavailable' })"
NON_JSON_502 = (
    "async () => ({ status: 502, ok: false, json: async () => { throw new Error('html'); } })"
)
UNREADABLE_200 = (
    "async () => ({ status: 200, ok: true, json: async () => { throw new Error('cut off'); } })"
)
FAILURES = [NETWORK_ERROR, SERVER_ERROR, PLAIN_503, NON_JSON_502, UNREADABLE_200]
FAILURE_IDS = ["network", "http-500", "plain-503", "non-json-502", "unreadable-200"]
# Successful statuses whose body does not name a task.
MALFORMED_BODIES = {
    "missing": {"status": "accepted"},
    "null-id": {"task_id": None},
    "empty-id": {"task_id": ""},
    "blank-id": {"task_id": "  "},
    "number-id": {"task_id": 42},
    "object-id": {"task_id": {}},
    "null-body": None,
    "array-body": [],
    "string-body": "ok",
}
malformed_success = pytest.mark.parametrize(
    "body", MALFORMED_BODIES.values(), ids=MALFORMED_BODIES.keys()
)


def _scenario(tmp_path: Path, steps: str) -> Any:
    return _run(
        tmp_path,
        HARNESS
        + _esc()
        + "".join(
            _function(name)
            for name in (
                "renderRoutingUnavailable",
                "setFormSubmitting",
                "clearInferenceMeta",
                "updateRoutingObservation",
                "hideCollaborationLifecycle",
                "stopResultPolling",
            )
        )
        + "".join(
            _async_function(name)
            for name in (
                "fetchRoutingDecision",
                "fetchTaskCollaboration",
                "pollTaskResult",
                "refreshSystem",
            )
        )
        + _block("    taskForm.onsubmit = ", "\n    };\n")
        + "(async () => {\nawait submit('prompt A');\n"
        + steps
        + "\n})().then(out => emit(JSON.stringify(out)));",
    )


@pytest.mark.parametrize("failure", FAILURES, ids=FAILURE_IDS)
def test_failed_submission_keeps_following_the_running_task(tmp_path: Path, failure: str) -> None:
    out = _scenario(
        tmp_path,
        f"""
        await firePolls();
        const before = view();
        post = {failure};
        await submit('prompt B');
        await refreshSystem();
        const after = view(), message = error();
        results.A = 'completed';
        await firePolls();
        return {{ before, after, message, end: view(), submitting: submitBtn.disabled }};
        """,
    )
    assert out["before"]["timers"] == 1
    assert out["before"]["collab"] == ["block", "A"]
    assert "agent-A is processing" in out["before"]["status"]
    assert out["after"] == out["before"]
    assert out["message"][0] == "block"
    assert out["message"][1]
    assert out["submitting"] is False
    # The task is still followed to its real outcome.
    assert out["end"]["result"] == out["end"]["copy"] == "output A"
    assert out["end"]["copyDisabled"] is False
    assert "completed this task" in out["end"]["status"]
    assert out["end"]["timers"] == 0


def test_running_task_is_followed_while_a_submission_is_pending(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        """
        let fail;
        post = () => new Promise((_, reject) => { fail = reject; });
        const submission = submit('prompt B');
        await settle();
        results.A = 'completed';
        await firePolls();
        const pending = view();
        fail(new TypeError('Failed to fetch'));
        await submission;
        return { pending, after: view() };
        """,
    )
    assert out["pending"]["copy"] == "output A"
    assert out["after"] == out["pending"]


def test_failed_submission_with_a_poll_in_flight_keeps_one_poll(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"""
        let release;
        resultGate = new Promise(resolve => {{ release = resolve; }});
        await firePolls();
        post = {NETWORK_ERROR};
        await submit('prompt B');
        release();
        await settle();
        return view();
        """,
    )
    assert out["timers"] == 1
    assert out["activeTaskId"] == "A"
    assert out["collab"] == ["block", "A"]


@malformed_success
@pytest.mark.parametrize("status", [200, 202])
def test_success_without_a_task_id_keeps_following_the_running_task(
    tmp_path: Path, status: int, body: Any
) -> None:
    out = _scenario(
        tmp_path,
        f"""
        await firePolls();
        const before = view();
        post = async () => reply({status}, {json.dumps(body)});
        await submit('prompt B');
        await refreshSystem();
        const after = view(), message = error();
        polled.length = 0;
        results.A = 'completed';
        await firePolls();
        return {{
          before, after, message, polled, end: view(),
          submitting: submitBtn.disabled, prompt: promptInput.value,
        }};
        """,
    )
    assert out["before"]["timers"] == 1
    assert out["after"] == out["before"]
    # The outcome is unknown: the message must not claim nothing was created.
    assert out["message"][0] == "block"
    assert "did not return a task ID" in out["message"][1]
    assert "may have been created" in out["message"][1]
    assert out["submitting"] is False
    assert out["prompt"] == "prompt B"
    assert out["polled"] == ["A"]
    assert out["end"]["copy"] == "output A"
    assert out["end"]["timers"] == 0


@malformed_success
def test_success_without_a_task_id_keeps_a_completed_result(tmp_path: Path, body: Any) -> None:
    out = _scenario(
        tmp_path,
        f"""
        results.A = 'completed';
        await firePolls();
        const before = view();
        post = async () => reply(202, {json.dumps(body)});
        await submit('prompt B');
        await refreshSystem();
        polled.length = 0;
        await firePolls();
        return {{ before, after: view(), polled }};
        """,
    )
    assert out["before"]["copy"] == "output A"
    assert out["before"]["copyDisabled"] is False
    assert out["after"] == out["before"]
    assert out["polled"] == []


@malformed_success
def test_success_without_a_task_id_with_a_poll_in_flight_keeps_one_poll(
    tmp_path: Path, body: Any
) -> None:
    out = _scenario(
        tmp_path,
        f"""
        let release;
        resultGate = new Promise(resolve => {{ release = resolve; }});
        await firePolls();
        post = async () => reply(202, {json.dumps(body)});
        await submit('prompt B');
        release();
        await settle();
        const after = view();
        polled.length = 0;
        await firePolls();
        return {{ after, polled }};
        """,
    )
    assert out["after"]["timers"] == 1
    assert out["after"]["shown"] == ["A", "prompt A"]
    assert out["after"]["activeTaskId"] == "A"
    assert out["after"]["collab"] == ["block", "A"]
    assert out["polled"] == ["A"]


@pytest.mark.parametrize("status", [200, 202])
@pytest.mark.parametrize("in_flight", [False, True])
def test_accepted_submission_replaces_the_running_task(
    tmp_path: Path, in_flight: bool, status: int
) -> None:
    out = _scenario(
        tmp_path,
        f"""
        let release = () => {{}};
        if ({json.dumps(in_flight)}) {{
          resultGate = new Promise(resolve => {{ release = resolve; }});
          await firePolls();
        }}
        post = async () => reply({status}, {{ task_id: 'B' }});
        results.A = 'completed';
        await submit('prompt B');
        release();
        await settle();
        polled.length = 0;
        await firePolls();
        return {{ view: view(), polled }};
        """,
    )
    assert out["polled"] == ["B"]
    assert out["view"]["shown"] == ["B", "prompt B"]
    assert out["view"]["activeTaskId"] == "B"
    assert out["view"]["collab"] == ["block", "B"]
    assert out["view"]["copy"] == ""
    assert out["view"]["copyDisabled"] is True
    assert out["view"]["timers"] == 1


@pytest.mark.parametrize("in_flight", [False, True])
@pytest.mark.parametrize("task_id", ["R", None])
def test_capability_rejection_replaces_the_running_task(
    tmp_path: Path, task_id: str | None, in_flight: bool
) -> None:
    detail = {"error": "capability_unavailable", "capability": "research", "message": "none"}
    if task_id:
        detail["task_id"] = task_id
    out = _scenario(
        tmp_path,
        f"""
        let release = () => {{}};
        if ({json.dumps(in_flight)}) {{
          resultGate = new Promise(resolve => {{ release = resolve; }});
          await firePolls();
        }}
        post = async () => reply(503, {json.dumps({"detail": detail})});
        await submit('prompt B');
        release();
        await settle();
        await refreshSystem();
        polled.length = 0;
        await firePolls();
        return {{ view: view(), polled }};
        """,
    )
    assert out["polled"] == []
    assert out["view"]["timers"] == 0
    assert out["view"]["shown"] == [task_id, "prompt B"]
    assert out["view"]["activeTaskId"] == task_id
    assert out["view"]["collab"] == ["none", ""]
    assert out["view"]["progress"] == "none"
    assert "Routing Failed" in out["view"]["status"]
    assert out["view"]["copyDisabled"] is True


@pytest.mark.parametrize(
    "result",
    [
        "completed",
        "failed",
        "error",
        "claim_timed_out",
        "dispatch_failed",
        "cancelled",
        "recovery_required",
        500,
    ],
)
def test_failed_submission_leaves_a_stopped_task_as_it_was(
    tmp_path: Path, result: str | int
) -> None:
    out = _scenario(
        tmp_path,
        f"""
        results.A = {json.dumps(result)};
        await firePolls();
        const before = view();
        post = {NETWORK_ERROR};
        await submit('prompt B');
        await refreshSystem();
        polled.length = 0;
        await firePolls();
        return {{ before, after: view(), polled }};
        """,
    )
    assert out["before"]["timers"] == 0
    assert out["before"]["collab"] == ["block", "A"]
    assert out["after"] == out["before"]
    assert out["polled"] == []


def test_failed_submission_does_not_restart_a_timed_out_poll(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        f"""
        pollAttempts = MAX_POLL_ATTEMPTS;
        await firePolls();
        const before = view();
        post = {NETWORK_ERROR};
        await submit('prompt B');
        await refreshSystem();
        return {{ before, after: view() }};
        """,
    )
    assert "timed out" in out["before"]["status"]
    assert out["before"]["timers"] == 0
    assert out["after"] == out["before"]


def test_an_admission_denial_shows_its_message_and_keeps_the_task(tmp_path: Path) -> None:
    out = _scenario(
        tmp_path,
        """
        post = async () => reply(429, { detail: { error: 'rate_limited', message: 'Try later.' } });
        const before = view();
        await submit('prompt B');
        return { before, after: view(), message: error() };
        """,
    )
    assert out["after"] == out["before"]
    assert out["message"] == ["block", "Try later."]
