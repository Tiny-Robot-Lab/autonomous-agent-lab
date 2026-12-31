# Tiny Agent Lab

Tiny Agent Lab is Lab #1 under the [Tiny Robot Lab](https://tinyrobotlab.com) learning project (technical repository: `autonomous-agent-lab`).

It is a non-commercial, open-source educational testbed for exploring how modern AI and autonomous-agent systems actually work by building them from scratch: asynchronous messaging queues, dynamic capability registration, heartbeat liveness policies, evidence-conditioned synthesis, and provider-neutral Clean Architecture boundaries.

- **Latest Published Release:** [`v0.6.5 — Execution Story Operator Slice`](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/releases/tag/v0.6.5)
- **Repository Version:** `v0.6.5 — Execution Story Operator Slice` (deployed to production)
- **Live Experimental Lab:** [Tiny Agent Lab](https://agents.tinyrobotlab.com)
- **Umbrella Website:** [Tiny Robot Lab](https://tinyrobotlab.com)

## Architecture

- **Domain:** rules and data models with no framework dependencies.
- **Application:** use cases and ports (interfaces).
- **Infrastructure:** Redis adapters and external implementations.
- **Presentation:** HTTP API and browser dashboard.

Dependency direction is inward: presentation/infrastructure -> application -> domain.

## Milestones

- **v0.1.0 — Initial Worker Prototype**: The orchestrator accepts a task, Redis transports it, and a worker processes it while publishing state. A small dashboard shows agent state and recent events.
- **v0.2.0 — Multi-Agent Research Prototype**: Automatic capability-based task routing, independent Research Agent service, grounded Tavily research retrieval, pluggable Cloudflare inference synthesis, persistent task results, observable agent capabilities and providers, and the Prototype Console interface.
- **v0.3.0 — Dynamic Orchestration**: Runtime capability discovery, heartbeat liveness tracking, deterministic candidate selection, advertised delivery target queues, and comprehensive routing observability.
- **v0.4.0 — Resilient Multi-Provider Inference**: Provider-neutral inference availability and health observation, integration of Google Gemini as a second real inference provider alongside Cloudflare Workers AI, deterministic provider selection policy, graceful fallback traversal across configured provider priority chains, per-attempt operational inference telemetry, deterministic provider failure and fallback simulation test suites, and Prototype Console visibility into provider execution and fallback transitions without dependency on any single model provider.
- **v0.5.0 — Tool-Using Agents**: Bounded provider-neutral tool-use coordination (discovery → selection → validation → authorization → execution → continuation, with at most one tool invocation plus one continuation step), runtime tool discovery and registry with tool capability metadata, MCP client integration with a Tavily-access prototype, explicit tool permission and authorization boundaries with security auditing, a tool execution telemetry contract, and Prototype Console display of tool execution entries and inference fallback attempt history.
- **v0.6.0 — Multi-Agent Collaboration**: Governed Research-to-Analysis delegation with platform-owned lineage and bounded delegation authority, bounded delegation waves with authoritative barrier outcomes, parents that yield while children run and resume as a new fenced turn, authoritative aggregation of child contributions, an authenticated execution-trace API, a Collaboration Lifecycle card in the Prototype Console, and reachability metadata maintained for later runtime discovery (not yet activated).

### v0.6.5 — Execution Story Operator Slice

This version adds authenticated `trace/v2` and `execution-story/v1` routes for a `trace_reader` principal, an offline reader for saved stories, and UTC timestamps in the Prototype Console. There is no public story access, no story viewer and no execution tree.

It was deployed to production and [accepted](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/351) on 2026-12-30, and is published as an immutable [GitHub release](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/releases/tag/v0.6.5). Rolling back to v0.6.0 and recovery from failures have not been validated. See the [release notes](docs/releases/v0.6.5.md).

## Start

The steps below start the full local stack in the intended v0.6.0 demonstration configuration. Run them from the repository root. Generated secrets stay local: `.secrets/redis/` and `.env` are ignored by Git.

1. Create the local Python environment (the credential scripts use it):
   ```bash
   python3.12 -m venv .venv
   .venv/bin/python -m pip install -r requirements-dev.txt
   ```
2. Copy the template: `cp .env.example .env`. It sets `TINY_AGENT_LAB_REDIS_SECRET_ROOT=./.secrets/redis`, which Compose requires to find the Redis secret files. The path is relative to the directory holding `compose.yaml`.

   **If you already have a `.env`,** do not copy over it, because you would lose your settings and generated credentials. Add the `TINY_AGENT_LAB_REDIS_SECRET_ROOT=./.secrets/redis` line to it by hand. A variable of the same name in your shell takes precedence over `.env`.

   The relative value is for a local checkout only. A release-bundle deployment must set an absolute host path to its own secret directory.
3. Generate the Redis ACL credentials that Compose mounts as secrets:
   `.venv/bin/python scripts/generate_redis_secrets.py`
   (writes `.secrets/redis/`; check with `--status`).
4. Generate the runtime credentials for authenticated claim:
   `.venv/bin/python scripts/generate_runtime_credentials.py`
   This appends a managed block to `.env` with `TASK_DELIVERY_MODE=authenticated_claim`, the two peppers, `RUNTIME_PRINCIPALS_JSON`, and the runtime bearer tokens. Check it with `--status`, which never prints secret values.
5. Select the demonstration delegation mode by adding this line to `.env`:
   `RESEARCH_DELEGATION_MODE=delegate_analysis_wave`
6. Start the stack: `docker compose up --build -d`.
7. Open `http://localhost:8080` and submit a research-style task.
8. Inspect with `docker compose ps` and `docker compose logs -f`.

Without steps 4 and 5, the stack runs with the safe source defaults: `legacy_push` delivery and `complete_locally` research, with no delegation.

On a workstation without the public tunnel, Compose warns that `CLOUDFLARE_TUNNEL_TOKEN` is not set and the `cloudflared` container cannot connect. That is expected; the rest of the stack works locally. Never invent a tunnel token.

**Upgrading an existing deployment to v0.6.0:** v0.6.0 adds Redis ACL selectors. Recreate Redis so the ACL is re-rendered (`docker compose up -d --force-recreate redis`) before restarting the application services. See [Redis Replay and Dispatch Operations](docs/redis-replay-and-dispatch.md#reachability-key-families-v060).

From another computer on your LAN, use `http://<windows-host-ip>:8080` after allowing TCP 8080 through the Windows firewall. Do not expose Redis directly.

## Collaboration in the v0.6.0 demonstration

With `TASK_DELIVERY_MODE=authenticated_claim` and `RESEARCH_DELEGATION_MODE=delegate_analysis_wave`, **every task routed to the Research Agent delegates**. The Research Agent stages its research material, proposes a wave of three Analysis children (security, reliability, and operations analysis) under a wait-for-all barrier, and yields. The platform resolves the barrier, and a Research Agent resumes the parent as a new fenced turn to synthesize the children's contributions. Tasks routed to the General Worker do not delegate.

The Compose deployment has one Analysis runtime. The three children are governed independently but may run one after another rather than at the same time, so a delegated task takes noticeably longer than a local one.

The **Collaboration Lifecycle** card in the Prototype Console appears for tasks that delegated. It shows the parent's status, the wave and its barrier resolution, each child's status, and the structured child contributions, all read from the authoritative collaboration projection (`GET /api/tasks/{task_id}/collaboration`). It is not the execution trace. The full cross-agent execution trace is a separate, authenticated API (`GET /api/tasks/{root_task_id}/trace`) that requires a runtime principal with the `trace_reader` capability. The credential generator does not create such a principal, and the console does not call that API. v0.6.0 does not include a full Execution Story or execution-tree view.

What visitors may see:

- **Completed**: the parent finished after resuming, and its result includes the children's contributions.
- **Failed**: a task or child turn ended with an allowlisted failure code. A failed child's failure is recorded as its contribution; the parent can still resume.
- **Claim Timed Out**: a child was not claimed before its claim deadline.
- **TIMED_OUT wave**: the wave deadline passed. Finished children count, unfinished children are closed, and the parent resumes with what completed.
- **UNSATISFIABLE wave**: a partial barrier can no longer be met. This appears only with the partial barrier policy, which is not the public demonstration mode.
- **CANCELLED wave**: an operator cancelled the wave, and the parent ends as cancelled without resuming.
- **Residual Closed**: a child that had not finished when the wave resolved was closed by the platform.
- **Research Resumed (Executing)**: the parent is running its resumed turn after the barrier resolved.

### Known v0.6.0 limitations

- Runtime work discovery and recovery are not yet active (Issue #281). A lost wake-up hint, a lost claim response, a `restore_claimable` without a new hint, or a restart can leave durable work waiting with nothing picking it up. Authoritative state and fencing stay correct; the work is stranded, not corrupted.
- Delegation is selected per deployment, not per task.
- Children of one wave may run sequentially on the single Analysis runtime.
- The three Analysis children of the demonstration wave can return identical reports: the deterministic analyzer does not use a child's stated intent.
- Tiny Agent Lab is an experimental learning lab. It is not production-ready software.

## Prototype Console

The Prototype Console provides a unified, approachable browser interface (`GET /`) for demonstrating and interacting with the lab:

- **Task Submission & Observability**: Enter natural-language prompts with client-side validation and live progress feedback.
- **Automatic Capability Routing**: Agent selection is fully automatic—the platform analyzes prompt requirements on the backend and dispatches to either the General Worker or Research Agent without requiring manual agent selection.
- **Analysis Agent**: A separate service advertises `analysis` at `agent.tasks.analysis` for explicit dispatch. Normal task submission remains limited to the General Worker and Research Agent; the console does not automatically select the Analysis Agent.
- **Result Presentation & Inference Metadata**: View synthesized research output with formatted headings, numbered findings, preserved line breaks, and safe clickable links (`http`/`https` only, `rel="noopener noreferrer"`). When complete, displays successful inference execution metadata including provider name, model (when known), latency in milliseconds, and human-friendly attempt number. When multiple inference attempts occurred, shows a compact prior-attempt ("Fallback from") note; when all providers fail, shows per-attempt failure reasons. Includes quick "Copy Result" and "New Task" workflows.
- **Available Agents Registry & Provider Priority**: Inspect registered autonomous agents, their operational state (`idle`, `working`, `error`), active task assignments, separate retrieval provider configuration, and configured inference-provider priority chains (`1. provider1 → 2. provider2`), with truthful indication that provider health is evaluated per task rather than continuously persisted.
- **Activity Timeline, Fallback & Tool Transitions**: Expand the timeline (collapsed by default; its summary shows how many recent events it holds, across all tasks) to monitor live operational transitions and task events emitted asynchronously over Redis, featuring visually highlighted entries and compact transition details (`failed provider → target provider`, reason, and attempt) when inference fallbacks occur, plus tool-execution entries (tool name, call ID, succeeded/failed status, duration, and error code when present) for events carrying tool execution telemetry. Tool execution is bounded to a single invocation plus one continuation step per the coordination policy, and entries appear only where tool telemetry is emitted—not as general end-to-end tool use in every agent runtime.
- **Collaboration Lifecycle**: For delegated tasks, a read-only card shows the authoritative parent, wave, barrier, child, and contribution state described above.
- **Server-Side Credential Isolation**: All provider keys and tokens remain strictly server-side within container environments and are never transmitted to or stored within the browser console.

To access the console:
1. Start the stack: `docker compose up --build -d`
2. Open `http://localhost:8080` in any modern web browser.


## Quality checks

Use the repository-local Python environment for development and tests:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
docker compose config --quiet
```

External-provider tests are always deselected unless explicitly enabled. To run
the live Tavily check, use
`.venv/bin/python -m pytest --run-external-providers -m external_provider tests/test_tavily_mcp_live.py -s`.
This deliberately contacts the configured external provider.

For full details on our seven validation layers, container packaging tests, isolated Redis integration suite, and release-validation guidance, see the [Testing Strategy](docs/testing-strategy.md).

## What comes next

See the [Roadmap](ROADMAP.md). v0.6.5 adds the Execution Story operator slice: authenticated `trace/v2` and `execution-story/v1` routes, and an offline reader for saved stories ([release notes](docs/releases/v0.6.5.md)). The next planned milestone is v0.7.0 — Planning and Multi-Step Work. The execution-tree view and Issue #281 (runtime work discovery and recovery activation) remain outstanding and are not yet allocated to a milestone. Planning and Memory remain planned capabilities.

## Scope & Limitations

This project is an experimental learning laboratory, not an enterprise product, marketing tool, or commercial SaaS. We build features to understand distributed agent patterns and tradeoffs:
- Evidence ranking heuristics filter noise but do not provide mathematical proof of factual truth.
- Cross-domain keyword overlap indicates topical relevance, not deep semantic corroboration.
- Retrieval quality is strictly bounded by what upstream search providers return.

## Security & CI

Public repository integrity and security rely on standard GitHub-native mechanisms:
- **Continuous Integration:** GitHub Actions runs automated unit tests, Redis integration, ACL, and rotation tests against a disposable ACL-enforced Redis container, container packaging validation, and Ruff lint checks without external provider credentials. See the [Testing Strategy](docs/testing-strategy.md).
- **Dependabot:** Regularly monitors Python dependencies, GitHub Actions, and Docker base images for known vulnerabilities.
- **Security Policies:** See [SECURITY.md](SECURITY.md) for vulnerability reporting guidelines and credential hygiene policies.

## License

This project is open-source software licensed under the [GNU Affero General Public License v3.0](LICENSE) (SPDX: `AGPL-3.0-only`). See [LICENSE](LICENSE) for the full license text.
