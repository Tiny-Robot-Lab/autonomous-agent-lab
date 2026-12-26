# Tiny Agent Lab Architecture

## 1. Project Purpose & System Context

**Tiny Agent Lab** is an independent, host-agnostic experimental testbed designed for research into:
* Autonomous agent state machines and lifecycles.
* Asynchronous message-driven agent-to-agent communication and task dispatching.
* Dynamic capability-based routing and candidate discovery with liveness evaluation.
* Specialized multi-agent execution (General Worker, Grounded Research Agent, and an independently dispatch-targeted Analysis Agent).
* Model Context Protocol (MCP) and tool integrations.
* Persistent state storage, decision recording, and real-time observability.
* Clean Architecture concentric boundaries and credential isolation.

### Authoritative Architecture Diagrams
* **Standalone Vector SVG**: [docs/architecture.svg](architecture.svg) — Slide-grade vector diagram rendered directly below; optimized for 30-second architectural comprehension on high-resolution displays and slides.
* **Editable Draw.io XML**: [docs/architecture.drawio](architecture.drawio) — Authoritative diagram model for iterative design, compatible with [draw.io](https://app.diagrams.net/) and the VS Code Draw.io extension (`hediet.vscode-drawio`).

![Tiny Agent Lab System Architecture](architecture.svg)

### Explicit Independence
This repository is completely greenfield and independent. It maintains no coupling, shared code, or inherited assumptions from any external codebase or predecessor project.

---

## 2. Hosting & Deployment Models

### Current Hosting Model
* **Runtime Containerization**: Docker Compose (`compose.yaml`).
* **Network Topology**: Single bridge network (`agent_net`) with port mapping for the presentation dashboard (`8080:8080`) and internal DNS routing (`orchestrator`, `worker`, `research-agent`, `analysis-agent`, `redis`).
* **Container Inventory**:
  1. `orchestrator`: Presentation API and dynamic capability orchestration engine.
  2. `worker`: General computation agent (`worker-1`) consuming `agent.tasks.general`.
  3. `research-agent`: Specialized autonomous research agent (`research-agent-1`) consuming `agent.tasks.research`.
  4. `analysis-agent`: Deterministic structural analysis agent (`analysis-agent-1`) consuming `agent.tasks.analysis`.
  5. `redis`: Append-Only File (AOF) state, message queue, and stream hub (`redis:7-alpine`).
  6. `cloudflared`: Optional secure tunnel container for zero-port-forward remote ingress.

### External System Boundaries
* **Tavily Search API**: Grounded web search retrieval (`https://api.tavily.com/search`).
* **Cloudflare Workers AI**: Serverless LLM synthesis (`@cf/mistralai/mistral-small-3.1-24b-instruct`) with strict output token budget.

---

## 3. Clean Architecture & Layer Boundaries

The codebase strictly enforces Clean Architecture concentric layering with inward-pointing dependencies. The application core remains 100% decoupled from web frameworks, storage engines, and external AI providers. The authoritative system architecture diagram above illustrates how these concentric rings map onto runtime services, messaging paths, and external providers.

### Architectural Layering & Dependency Inversion

1. **Domain Layer (Center Ring)**: Pure business logic and domain invariants. Encapsulates intent routing rules (`DeterministicCapabilityRouter`), capability classifications (`AgentCapability`), candidate selection policies (`DeterministicSelectionPolicy`), and deterministic structural analysis of supplied text. Contains zero dependencies on infrastructure, databases, or frameworks.
2. **Application Layer (Use Cases & Ports)**: Orchestrates business flows (`SubmitTask`, `GetRoutingDecision`, `FindCandidatesByCapability`, and Analysis Agent task processing). Declares abstract Ports (Protocols) such as `TaskDispatcher`, `TaskQueue`, `StateReader`, `RoutingRecorder`, `ResultReader`, `EventPublisher`, and `MaterialAnalyzer`. Does not know about Redis, HTTP, or external cloud providers.
3. **Infrastructure Layer (Adapters)**: Implements application ports with concrete technologies. `RedisGateway` connects the orchestrator to Redis data structures; service-local `RedisBus` adapters connect agents to dispatch queues; `TavilySearchExecutor` and `CloudflareInferenceProvider` adapt external APIs.
4. **Presentation Layer (Outer Ring)**: Exposes FastAPI REST endpoints (`/api/tasks`, `/api/tasks/{id}/routing`, `/api/tasks/{id}/result`, `/api/tasks/{id}/delegations`, `/api/tasks/{id}/completion`, `/api/agents`, `/api/events`) and serves the Prototype Console single-page web application. Interacts exclusively with Application use cases and queries.
5. **Shared Contracts (`agent_contracts`)**: Cross-boundary data primitives (`TaskRequested`, `TaskResult`, `RoutingDecision`, `CandidateEvaluation`, `AgentHeartbeat`, `AgentEvent`, `AgentCandidate`, `AgentAvailability`, `LivenessPolicy`). Technology-neutral dataclasses with strict versioning and automated credential sanitization.

### Layer Definitions & Invariants

| Layer | Components | Inward Dependencies | Disallowed Dependencies |
| :--- | :--- | :--- | :--- |
| **Domain** | Entities (`Task`), Capability enums (`AgentCapability`), Intent routers (`DeterministicCapabilityRouter`), Selection policies (`DeterministicSelectionPolicy`), Domain errors (`CapabilityUnavailableError`). | Standard library only. | **Zero** external libraries. No FastAPI, Redis, Docker, Tavily, or Cloudflare. |
| **Application** | Use cases (`SubmitTask`), queries (`GetRoutingDecision`, `FindCandidatesByCapability`, `GetAgentStates`, `GetRecentEvents`, `GetTaskResult`), abstract ports/protocols (`TaskDispatcher`, `TaskQueue`, `StateReader`, `ResultReader`, `RoutingRecorder`, `EventPublisher`). | Domain models, standard library, shared contracts. | Concrete infrastructure adapters, database drivers, web frameworks (`redis`, `fastapi`, `httpx`). |
| **Infrastructure** | Concrete adapters implementing ports (`RedisGateway`, `RedisBus`), external client executors (`TavilySearchExecutor`, `CloudflareInferenceProvider`), factory helpers (`create_research_executor`, `create_inference_provider`). | Application ports, shared contracts, third-party drivers (`redis.asyncio`, `httpx`). | Presentation layer, domain bypass. |
| **Presentation** | HTTP REST endpoints (`api.py`), static Prototype Console dashboard (`index.html`), request schemas (`TaskInput`), response serialization. | Application use cases and queries, standard library, FastAPI/Pydantic. | Direct access to concrete infrastructure adapters; presentation must never query `RedisGateway` directly. |
| **Shared Contracts** | Cross-boundary primitives (`TaskRequested`, `RoutingDecision`, `CandidateEvaluation`, `TaskResult`, `AgentEvent`, `AgentHeartbeat`, `AgentCandidate`, `AgentAvailability`, `LivenessPolicy`). | Standard library (`dataclasses`, `json`, `uuid`, `datetime`). | Infrastructure details, service-internal logic, database formatting rules. |

---

## 4. Composition Root & Dependency Injection

The application adheres to the **Composition Root pattern** rather than scattering dependency decorators across routes:

* **Factory Function**: The orchestrator presentation layer exposes `create_app(settings, gateway, task_queue, state_reader) -> FastAPI`.
* **Central Wiring**: The composition root constructs concrete infrastructure adapters (`RedisGateway`), wires them into application commands (`SubmitTask`) and queries (`GetAgentStates`, `GetRecentEvents`, `GetRoutingDecision`, `GetTaskResult`), and attaches them to `app.state`.
* **Resource Lifecycle**: FastAPI's `lifespan` context manager governs connection pools, guaranteeing that `gateway.aclose()` executes gracefully during SIGTERM/shutdown.
* **Test Isolation**: Tests instantiate `create_app()` passing lightweight in-memory fake adapters, running full endpoint validation without connecting to Redis or binding ports.

---

## 5. End-to-End Orchestration & Execution Flows

### Flow 1: Task Submission & Capability Routing
1. **Submission**: The operator submits a task prompt via the Prototype Console or `POST /api/tasks`.
2. **Intent Classification**: `SubmitTask` use case invokes `DeterministicCapabilityRouter` to determine the required capability:
   - Keywords matching research/investigation (e.g. *research, investigate, compare, analyze*) resolve to `AgentCapability.RESEARCH`.
   - General computation tasks resolve to `AgentCapability.GENERAL`.
3. **Candidate Discovery & Liveness Check**: `SubmitTask` invokes `CandidateFinder` (`FindCandidatesByCapability`), which queries registered agents from `agent.registry:*` and evaluates their latest pulse in `agent.heartbeat:*` using `LivenessPolicy` (must be `READY` and heartbeat fresher than stale threshold).
4. **Agent Selection**:
   - If eligible candidates exist, `DeterministicSelectionPolicy` deterministically selects the optimal candidate based on heartbeat freshness and agent ID.
   - If zero eligible candidates exist, `RoutingDecision` is recorded as rejected, an error event is emitted, and `CapabilityUnavailableError` is raised (HTTP 503).
5. **Decision Recording**: `SubmitTask` constructs a structured, immutable `RoutingDecision` capturing the task ID, prompt classification, required capabilities, candidate evaluations, selected agent ID, dispatch target queue, and selection rationale. It persists this record via `RoutingRecorder.record_routing_decision()` to `task.routing:{task_id}`.
6. **Task Dispatch**: `SubmitTask` dispatches `TaskRequested` to the selected candidate's advertised target queue (e.g. `agent.tasks.research` or `agent.tasks.general`) via `TaskDispatcher`.

The Analysis Agent advertises `analysis` and `agent.tasks.analysis`, but it is not part of the `general | research` user-routing vocabulary. Producers that explicitly dispatch to the advertised target can reach it; normal task submission does not automatically select it.

### Flow 2: Agent Execution

1. **Task Dequeue**: The target agent's `RedisBus` performs an atomic `BLPOP` on its queue.
2. **State Transition**: The agent transitions its state hash from `idle` to `working` and publishes an operational `working` event to `agent.events`.
3. **Execution**:
   - **General Worker (`worker-1`)**: Processes the prompt using its configured `InferenceProvider`.
   - **Research Agent (`research-agent-1`)**:
     a. **Retrieval**: Queries `TavilySearchExecutor` (`https://api.tavily.com/search`) for grounded web content and source URLs.
     b. **Context Formatting**: Assembles grounded search evidence into an explicit token-budgeted prompt.
     c. **LLM Synthesis**: Calls `CloudflareInferenceProvider` (`@cf/mistralai/mistral-small-3.1-24b-instruct`) with strict instructions to generate structured findings and concise source citations.
     d. **Truncation Detection**: Checks completion metadata and response boundaries to prevent silent mid-sentence truncation.
   - **Analysis Agent (`analysis-agent-1`)**: Deterministically counts paragraphs, sentences, and words; reports up to five repeated normalized content terms and question sentences; and states that it analyzed only the supplied material without retrieval. It does not claim factual verification or semantic understanding.
4. **Fenced Turn Completion**: The agent never writes canonical result or outcome keys directly. It submits a `CompletionCommand` (exactly one of a completed `TaskResult` or an allowlisted safe failure code) to `POST /api/tasks/{task_id}/completion` with the detached assignment proof in the `X-Assignment-Proof` header. The Orchestrator commits the canonical `TerminalOutcome` (deterministic `outcome_id`), the completion-command replay record, the assignment-completion audit, terminal lifecycle status, and active-claim retirement in one single-node Lua script — plus, for delegated children, the parent transition to `resumable` with exactly one non-secret Research wake-up hint. All expected validation rejections occur read-only with zero mutation; Redis serializes script execution atomically with respect to other clients, with no rollback claimed for unexpected command errors, host failures, out-of-memory conditions, or persistence failures. Identical retries return the recorded outcome with zero writes; agents publish only observational lifecycle events.
5. **State Reset**: The agent transitions its state back to `idle` (`Waiting for work`) and publishes an `idle` event to `agent.events`.

### Flow 3: Observability & Console Presentation
1. **Routing Progression**: The Prototype Console immediately queries `GET /api/tasks/{task_id}/routing` upon submission and renders a 5-step visual pipeline:
   $$\text{Submitted} \longrightarrow \text{Capability: RESEARCH} \longrightarrow \text{Candidates Evaluated} \longrightarrow \text{Selected Agent} \longrightarrow \text{Execution}$$
2. **Rationale & Diagnostics**: The console displays the decision rationale and an expandable disclosure with candidate evaluation telemetry (Agent ID, Type, Capabilities, Status, Eligibility).
3. **Result Polling**: The console polls `GET /api/tasks/{task_id}/result` until completed, then formats the output with clickable, secure source links.
4. **Unavailable Capabilities**: If rejected with HTTP 503, the console displays the progression failure, missing capability, and troubleshooting guidance.

---

## 6. Service Communication & Contract Purity

### Network Boundaries
1. Deployable services (`services/orchestrator`, `services/worker`, `services/research_agent`, `services/analysis_agent`) are isolated containers on Docker network `agent_net`.
2. Direct Python imports across service boundaries are strictly forbidden. One service must never import from another service's internal code tree.
3. Redis remains the authoritative substrate for task state, queues, wake-up hints, claims, fencing epochs, and atomic Lua projection. Assignment-backed runtime claim, acknowledgement, artifact staging, delegation, and completion additionally use authenticated HTTP boundaries exposed by the Orchestrator (`POST /api/tasks/claim`, `/api/assignments/{id}/acknowledge`, `/api/tasks/{id}/artifacts`, `/api/tasks/{id}/delegations`, `/api/tasks/{id}/completion`); in particular, runtime-to-Orchestrator turn completion travels over HTTP with the detached proof in the `X-Assignment-Proof` header, never over Redis pub/sub. Agent events remain observational only. Redis ACL separation is tracked by #229, not by this architecture.

### Shared Contract Purity
* Shared contracts reside in `packages/contracts/src/agent_contracts`.
* Contracts are strictly versioned (`version: int = 1`).
* Contracts expose technology-neutral representations (`to_dict()`, `to_json()`, `from_dict()`, `from_json()`).
* **Security & Credential Isolation**:
  - Contracts enforce recursive sanitization against disallowed metadata keys (`api_key`, `secret`, `token`, `password`, `auth`).
  - Provider tokens (`TAVILY_API_KEY`, `CLOUDFLARE_AI_API_TOKEN`) are strictly confined to worker container environments; they are never passed through contracts, stored in Redis, or returned to the browser.

---

## 7. Container Design & Persistence Principles

### Container Disposability
* Application containers do not own authoritative durable state and are designed to be disposable.
* Durable state is externalized to the Redis persistence volume (`redis_data`).
* Redis is configured with Append-Only File persistence (`--appendonly yes`) to provide persistence across container replacement and restart.

### Redis Key Namespace Structure

| Key Pattern | Data Structure | Purpose |
| :--- | :--- | :--- |
| `agent.tasks.general` | Redis List (FIFO) | Dispatch queue for General Worker (`RPUSH` / `BLPOP`). |
| `agent.tasks.research` | Redis List (FIFO) | Dispatch queue for Research Agent (`RPUSH` / `BLPOP`). |
| `agent.tasks.analysis` | Redis List (FIFO) | Explicit dispatch queue for Analysis Agent (`RPUSH` / `BLPOP`). |
| `agent.registry:{agent_id}` | Redis String / Hash | Static agent registration, capabilities, and target queue. |
| `agent.heartbeat:{agent_id}` | Redis String / JSON | Periodic liveness pulse, execution state, and ISO timestamp. |
| `task.routing:{task_id}` | Redis String / JSON | Structured `RoutingDecision` record (candidates, target, rationale). |
| `task.result:{task_id}` | Redis String / JSON | Canonical `TaskResult` for completed turns, written only by the platform completion projection (pre-boundary legacy records remain readable). |
| `task.outcome:{task_id}` | Redis String / JSON | Canonical `TerminalOutcome` controlling completed/failed state. |
| `task.completion:{task_id}:{completion_command_id}` | Redis String / JSON | Completion-command replay record binding transport identity to the semantic fingerprint and stored proof digest. |
| `task.assignment_completion:{task_id}:{assignment_id}` | Redis String / JSON | Versioned audit explaining why the active claim retired. |
| `agent.events` | Redis Stream (`XADD`) | Chronological operational audit log (maxlen=500). Observational only; never canonical completion evidence. |
| `task.claimable_v1:{capability}` | Redis Sorted Set | Derived claimable membership (member: task ID, score: claimable sequence). Discoverability only, never authority; maintained in v0.6.0 but not read by any production path (see §20). |
| `task.claimable_sequence_v1:{capability}` | Redis String (integer) | Derived per-capability monotonic sequence that orders claimable membership. Never decremented. |
| `task.pending_dispatch_v1:{capability}` | Redis Sorted Set | Derived active index of root tasks accepted as `pending_dispatch` (member: task ID, score: `0`). |
| `task.pending_dispatch_record_v1:{encoded_task_id}` | Redis String / JSON | Retained `PendingDispatchIntent` evidence. Kept after dispatch; does not establish active reachability. |
| `task.delivery_expiry_v1:{capability}` | Redis Sorted Set | Derived active index of claimed-but-unacknowledged deliveries (member: delivery identity, score: delivery deadline in epoch microseconds). |
| `task.delivery_expiry_record_v1:{delivery_identity}` | Redis String / JSON | Retained `ClaimedUnacknowledgedDelivery` evidence bound to one claim (task, assignment, fencing epoch). Kept after the index member is removed. |

The six reachability key families above are documented in detail, including mutation, ACL, and replay
ownership, in [Redis Replay and Dispatch Operations](redis-replay-and-dispatch.md#reachability-key-families-v060).

---

## 8. Agent State Machine & Error Recovery

The general Worker enforces this state machine for task execution. Specialist failure behavior is described separately below:

```text
       ┌──────────┐
       │   idle   │◄─────────────────────────────┐
       └────┬─────┘                              │
            │ (Picks up task via BLPOP)          │
            ▼                                    │
       ┌──────────┐                              │
       │ working  │                              │
       └────┬─────┘                              │
            │                                    │
     ┌──────┴────────────────┐                   │
     │ (Success)             │ (Execution Error) │
     ▼                       ▼                   │
┌──────────┐           ┌──────────┐              │
│   idle   │           │  error   │──────────────┘
└──────────┘           └──────────┘
```

1. **State vs. Event History**:
   * Current agent state is maintained in a Redis Hash / Heartbeat (`agent.heartbeat:{agent_id}`).
   * The complete chronological audit log is appended to a Redis Stream (`agent.events`).
2. **Failure State**:
   * When task processing raises an exception, agents append an `error` event to `agent.events` retaining the failed `task_id`.
   * The Worker subsequently publishes `idle`; the Research Agent and Analysis Agent do not immediately overwrite `error` with `idle`.
3. **Transport Resilience**:
   * Redis operations are wrapped in exponential backoff policies (`retry_with_backoff[T]`).
   * Only transport errors (`ConnectionError`, `TimeoutError`, `OSError`) are retried. Non-transport defects fail immediately.

---

## 9. Observability & Logging Standards

* **Standard Output**: All logs are emitted to `sys.stdout` via standard Python `logging`.
* **Format**: Standard text logging using `%(asctime)s [%(levelname)s] %(name)s: %(message)s`.
* **Log Levels**:
  * `INFO`: Process startup, registration, task dispatch, task completion.
  * `WARNING`: Handled task execution failures, recoverable transport retries.
  * `ERROR` / `CRITICAL`: Unrecoverable transport exhaustion, application exit.
* **Correlated Telemetry**: Task IDs and Agent IDs are explicitly logged at dispatch, routing, and completion boundaries.

---

## 10. Testing Strategy by Layer

Testing follows the pyramid structure and relies on zero live infrastructure or cloud accounts:

* **Domain Unit Tests** (`tests/test_domain.py`, `tests/test_routing_decision.py`): Invariant tests verifying prompt boundaries, intent routing, selection policies, and sensitive key scrubbing.
* **Application Unit Tests** (`tests/test_application.py`, `tests/test_runtime_dispatch.py`, `tests/test_unavailable_capability.py`): Command and query validation using lightweight in-memory test doubles (`FakeTaskQueue`, `FakeStateReader`, `FakeCandidateFinder`).
* **Contract Tests** (`tests/test_contracts.py`): Round-trip JSON and dictionary serialization/deserialization verification across all shared contracts.
* **Agent Tests** (`tests/test_worker.py`, `tests/test_research_agent.py`, `tests/test_analysis_agent.py`): Verification of worker state progression, research retrieval and synthesis, and deterministic analysis behavior and lifecycle.
* **Presentation Tests** (`tests/test_presentation.py`): Endpoint testing using `create_app()` configured with in-memory test doubles—validating HTML structure, progression elements, HTTP 503 error schemas, and routing endpoint responses without live Redis connections.

---

## 11. Environment & Dependency Governance

### Python Runtime Alignment
* **Standard Rule**: **Use one explicitly supported Python minor version across local development, tests, and service containers.**
* **Authoritative Runtime**: **Python 3.12** (`>=3.12,<3.13`).
* **Parity**: Local virtual environment, Orchestrator container, Worker container, Research Agent container, and Analysis Agent container all execute on CPython 3.12.x to prevent standard library drift.

### Dependency Management
* **Service Runtime Isolation**: Each service strictly maintains its own runtime dependencies in `services/<service>/requirements.txt`. Orchestrator web dependencies must never leak into worker containers.
* **Development Manifest**: The root `requirements-dev.txt` references all service manifests via `-r` and layers development/test tools (`pytest`, `anyio`, `ruff`).
* **Single Command Setup**: A clean checkout is provisioned locally via `python -m pip install -r requirements-dev.txt` or `make dev-install`.
* **Root `pyproject.toml` Role**: Acts strictly as workspace and tool configuration (`[tool.pytest.ini_options]`, `[tool.ruff]`, `requires-python`).

---

## 12. Technology Boundary & Deferred Capabilities

To preserve architectural simplicity and prevent speculative complexity, the following technologies are explicitly deferred:

| Deferred Technology | Reason for Deferral |
| :--- | :--- |
| **Relational Database (PostgreSQL)** | Redis AOF persistence completely satisfies current task queue, agent state, decision logging, and event stream needs. Relational storage will only be considered when complex multi-table analytical querying or relational durability requires it. |
| **Heavy Message Brokers (Kafka, RabbitMQ)** | Redis Lists and Streams are more than sufficient for current laboratory workloads without introducing JVM or Erlang cluster management. |
| **Kubernetes / Nomad** | Docker Compose bridge networking (`agent_net`) provides sufficient service discovery and container lifecycle management. |
| **Distributed APM (Jaeger, Prometheus, OTel)** | Stdout logging, routing diagnostic models, and Redis stream inspection satisfy current observability requirements without external telemetry collectors. |
| **Third-Party Agent Frameworks (LangChain, AutoGen, CrewAI)** | Agent prompt loops, state machines, and tool invocations must remain explicit Python domain code. External frameworks introduce heavy dependency churn and obfuscate boundary contracts. |

---

## 13. Governance: Modifying Architectural Boundaries

Significant architectural decisions require an Architecture Decision Record (ADR)
before implementation. Use the practical threshold and lightweight process in
[docs/adr/README.md](adr/README.md); routine implementation within accepted
boundaries does not require an ADR.

## 14. Runtime Tool Discovery Boundary

`agent_policy.ToolDiscoveryService` queries the shared `ToolRegistryReader` on
every discovery request and returns `ToolRegistration` values in registry order.
`ToolDiscoveryScope.categories` describes which catalog categories the caller
wants to inspect; an empty category set returns all currently registered tools.
The scope is immutable and category matching is case-insensitive.

Discovery eligibility is not execution authorization. It does not interpret
`AgentCapabilityMetadata.agent_type` or advertised `capabilities` as permission
grants, rank or select tools, or invoke them. Agent-type applicability is not
inferred from advertised capabilities; authorization grants are supplied
separately by trusted runtime composition.

`ToolRegistration.category` is the category source. A tool with
`ToolDefinition.metadata is None` can be discovered only after registration with
an explicit category; discovery does not synthesize metadata. The current
`InMemoryToolRegistry` is process-local: a discovery service sharing that live
instance sees later registrations, but this does not provide cross-process
discovery.

## 15. Bounded Provider-Neutral Tool Use

The tool-use policy consumes the current catalog through the existing
`ToolDiscoveryService`, then follows the stable boundaries of selection,
argument validation, an explicit authorization seam, execution, and a
continuation result. Selection contracts are provider-neutral and agent-neutral.
The deterministic selector is a replaceable reference implementation; its
matching behavior is not part of the selection contract.

The initial coordination policy permits at most one correction attempt, at most
one tool invocation, and one continuation path. The coordinator returns the
successful `ToolInvocationResult` for a concrete consumer to continue with; it
does not fabricate a natural-language synthesis or create an autonomous loop.
The current Research Agent and Worker flows are not wired to this generic
coordinator.

After validation and bounded correction, the coordinator authorizes the
effective invocation using a trusted `ToolAuthorizationContext`. Permission
scopes contain immutable exact-tool grants keyed by tool name and operation
type; they are separate from descriptive tool metadata and advertised agent
capabilities. Read-only and state-mutating operations both require a matching
grant, and state-mutating operations require an explicit `state_mutating`
grant.

The coordinator delivers a sanitized authorization-decision event before
crossing `ToolExecutionBoundary`. A denial never invokes the execution
boundary. If required audit delivery fails, the coordinator does not execute
even when authorization allowed; authorization, audit delivery, and execution
attempt remain separate outcomes. The event records authorization, not
execution success or failure; execution telemetry is outside this boundary.
`TrustedCompositionToolInvoker` performs invocation only and is not itself an
authorization or audit mechanism. Consumers must compose the coordinator with
an audit sink. Invocation authorization is not filesystem or network
sandboxing. Discovery remains process-local as described above.

## 16. Atomic Delegation Acceptance and Pending Child Claimability (Issue #221)

Issue #221 establishes the atomic Research-to-Analysis delegation acceptance boundary,
governed by ADR 0006 and ADR 0007.

* **API Endpoints**: `POST /api/tasks/{task_id}/artifacts` and `POST /api/tasks/{task_id}/delegations`
  expose artifact staging and delegation acceptance for active Research parent tasks.
* **Authentication and Proof Boundary**: Both endpoints require Bearer token authentication
  mapped to an active runtime principal authorized for capability `research`. The caller
  must supply the cryptographic assignment proof exclusively via the `X-Assignment-Proof`
  HTTP header. Supplying assignment proof in the JSON request body is strictly rejected
  (with `StageArtifactInput` enforcing `model_config = {"extra": "forbid"}`) to prevent
  secret persistence and leakage.
* **Analysis-Only Target Capability**: The acceptance boundary enforces that `target_capability`
  is strictly `"analysis"`. Arbitrary or general capability targets are rejected.
* **Child Claim Deadline**: The child task claim window is governed by `CHILD_CLAIM_DEADLINE_SECONDS`
  (default 120 seconds; configuration range 10 through 3600 seconds). A claim request is permitted
  when `now <= child_claim_deadline` and rejected with HTTP 409 Conflict when `now > child_claim_deadline`.
* **First Acceptance vs. Idempotent Replay**: First acceptance atomically transitions the parent
  task status to `waiting_for_children`, writes the child task input and status as `pending`,
  increments continuation history, retires the active parent claim, records the delegation
  decision and proposal, and writes a non-secret wake-up hint to `agent.hints.analysis`.
  Subsequent identical requests (matched by `proposal_id`, `assignment_id`, `bound_agent_id`,
  and proposal fingerprint) are treated as idempotent replays; they return the accepted proposal
  without mutating task status or emitting duplicate wake-up hints.
* **Zero Child Authority Grant**: The pending child task receives no delegation grant upon
  creation; sub-delegation by delegated children is explicitly disallowed in this phase.
* **Future Phases**: Resumption upon child task completion and fenced continuation remain
  deferred to Issues #222 and #223.
* **Redis Least-Privilege ACL**: The development and Compose runtime currently operates an
  unauthenticated Redis instance; fine-grained least-privilege ACL policies are tracked
  for subsequent operational hardening.

## 17. Universal Fenced Completion Boundary (Issue #222)

Issue #222 establishes the universal fenced completion boundary and canonical terminal
outcomes for every assignment-backed execution turn (initial, delegated child, and resumed
continuation), governed by ADR 0006 and ADR 0007 (Decision 11).

* **API Endpoint**: `POST /api/tasks/{task_id}/completion` exposes first completion and
  transport-neutral deterministic replay for active and retired turns.
* **Authentication and Proof Boundary**: The endpoint requires Bearer token authentication
  mapped to an active runtime principal, plus the cryptographic assignment proof exclusively
  via the `X-Assignment-Proof` HTTP header. Supplying `assignment_proof` (or any
  caller-asserted authority field, raw failure text, or secret-shaped key) in the JSON body
  is strictly rejected, and the plaintext proof is never persisted or logged.
* **Completion Contracts**: The provider-neutral, immutable, versioned `CompletionCommand`
  carries caller-generated transport identity (`completion_command_id`, bounded to 256
  characters), the assignment binding, the live execution kind (continuation versions only
  for `resumed_continuation`), and exactly one semantic branch: a completed `TaskResult`
  (canonical serialized size bounded to 65,536 UTF-8 bytes) or one allowlisted safe failure
  code (`EXECUTION_FAILED`, `PROVIDER_UNAVAILABLE`, `TOOL_DENIED`, `INVALID_INPUT`).
  `TerminalOutcome` carries the deterministic `outcome_id` derived from the canonical
  semantic fingerprint under the `tiny-agent-lab:terminal-outcome:v1:` domain separator, so
  identical semantic replays resolve to the same outcome.
* **First Completion vs. Retired Replay**: First completion requires the current active
  acknowledged claim, the current nonterminal task state, and no conflicting canonical
  records. Replay after claim retirement authorizes read-only against the persisted
  completion record, outcome, identities, semantic fingerprint, and stored proof digest;
  every failed retired-replay authorization normalizes to one generic HTTP 403 that reveals
  no result, outcome, command, task-state, or existence information.
* **Single-Script Projection**: One single-node Lua script (`COMPLETE_TURN_LUA`) checks the
  replay record first (identical retries return the stored outcome with zero writes; changed
  payloads fail closed), validates every type, decode, epoch, lineage, continuation, and
  conflict precondition read-only with zero mutation, then commits only prevalidated writes
  (canonical records, terminal status, claim retirement — plus, for delegated children,
  parent projection to `resumable` with exactly one non-secret Research wake-up hint).
  Redis serializes script execution atomically with respect to other clients; no rollback
  is claimed for unexpected command errors, host failures, out-of-memory conditions, or
  persistence failures. Failed turns persist no
  `TaskResult`.
* **Runtime Migration**: The General Worker, Research Agent, and Analysis Agent complete
  exclusively through this boundary; none writes canonical result or outcome keys directly,
  failures submit only allowlisted codes, and raw exceptions remain local. `agent.events`
  stay observational, and `GET /api/tasks/{task_id}/result` is outcome-driven (completed
  outcomes surface the canonical result, failed outcomes never fabricate one, legacy
  pre-boundary records remain readable).

## 18. Resumed Parent Continuation, Claim Expiry/Recovery, and Turn-Aware Telemetry (Issue #223)

Issue #223 implements resumed-parent pull-claim, Research continuation, claim expiry/recovery
handling, and turn-aware inference telemetry, governed by ADR 0005, ADR 0006, and ADR 0007
(Decisions 10, 11, 12, and 13).

* **Governed Continuation-Context Boundary**: `GET /api/tasks/{task_id}/continuation-context`
  provides an authenticated, bounded projection of parent and child context for resumed parent turns.
  The endpoint strictly validates that the caller holds the `research` capability, the bound agent
  matches the active claim, the detached `X-Assignment-Proof` header cryptographically validates
  against the active claim's proof digest, the active claim is in `state="acknowledged"` with
  `execution_kind="resumed_continuation"` and `continuation_version=1`, and the current fencing epoch
  matches the claim's epoch. The endpoint returns strictly the canonical `ResumedContinuationContext`:
  parent `TaskInput` v1, `TaskContinuation` v1 (`stage="incorporate_analysis_child"`), sealed parent
  `StageArtifact`, child `TerminalOutcome`, and the canonical `TaskResult` (only when the child task
  completed successfully). `ResumedContinuationContext` enforces that the continuation contains at least
  one artifact reference and that the sealed stage artifact unambiguously binds to an authoritative reference
  matching producing task, artifact ID, and artifact version. `OrchestratorClient` implements `ContinuationContextReader` through this boundary.
* **Production Resumed Research Path**: Research Agent processes wake-up hints from `agent.hints.research`
  (and initial tasks from `agent.tasks.research`). Resumed continuation turns pull-claim with
  `capability="research"`, `execution_kind="resumed_continuation"`, and `expected_continuation_version=1`,
  acknowledge assignment delivery, load the governed continuation context, and invoke
  `ResearchProcessor.run_once`. If the child task succeeded, the agent synthesizes parent evidence and
  child findings; if the child task failed or timed out (`claim_timed_out`), the agent produces degraded
  synthesis explicitly noting the child failure; if primary research evidence is missing or corrupt,
  it fails closed and submits an allowlisted `EXECUTION_FAILED` completion. Resumed turns complete
  fenced without worker instance affinity, and second-wave delegation is forbidden. The agent bus
  applies bounded queue fairness by alternating popping precedence between `agent.hints.research` and
  `agent.tasks.research`, preventing hint bursts from starving ordinary task dispatch.
* **Execution Claim Expiry and Recovery Handling**:
  - `EXECUTION_CLAIM_TIMEOUT_SECONDS` (bounded between 60.0 and 7200.0 seconds, default 900.0 seconds)
    governs acknowledged execution claim leases, distinct from `CLAIM_DELIVERY_LEASE_SECONDS` (which
    governs unacknowledged delivery leases).
  - Exact expiry equality boundary: `now <= execution_expires_at` means the claim remains valid and
    unexpired; expiry may only materialize when `now > execution_expires_at`. At exact equality, the
    task does not enter `recovery_required` and claims are not rejected as expired.
  - Unacknowledged delivery expiry allows immediate re-claim by falling back to prior claimable status;
    acknowledged execution claim expiry requires operator intervention and transitions task status to
    `recovery_required`, recording an immutable `ClaimExpiryRecord` at `task.claim_expiry:{task_id}`.
  - Expiry observations published to the event stream follow the repository's bounded `agent.events`
    convention, using approximate stream trimming with `MAXLEN ~ 500`.
  - Mutation-on-read semantics: Reading task status (`get_status`) or task result (`get_result`) evaluates
    expiry deterministically for that single task only. If a platform transition is already due
    (`now > child_claim_deadline` for pending children or `now > execution_expires_at` for acknowledged claims),
    the read atomically materializes the canonical transition (`claim_timed_out` or `recovery_required`).
    This operation is strictly task-scoped (no full-database scans), leaks no proofs or credentials, propagates
    data corruption safely as `CorruptAuthoritativeRecordError`, and is idempotent on repeated reads.
  - Two-phase task reads (Issue #326): `GET /api/tasks/{task_id}/result` and
    `GET /api/tasks/{task_id}/collaboration` first evaluate expiry as described above, then build the whole
    answer from one atomic, read-only snapshot of the recorded state. An answer therefore never mixes records
    from different moments. The two phases are not atomic together: a deadline that passes between them shows
    up on the next read.
    - A collaboration read first finds out which wave to capture. If the wave changes before the snapshot, the
      read tries again, up to three attempts, and then fails with a generic HTTP 500 rather than returning a
      mixed answer.
    - On the collaboration route, a record that the answer needs but that is not valid UTF-8 is reported as
      corruption (HTTP 500). It was previously reported as a bad request (HTTP 400). Invalid client input is
      still a 400, and a damaged record that the answer does not need is still ignored.
    - Finding N-01 of Issue #326 remains open. These routes need no authentication, and a read can still record
      an expiry that is already due. The snapshot phase itself never writes.
  - Legacy missing-expiry behavior: An acknowledged legacy `ActiveClaim` without `execution_expires_at`
    does not invent a deadline, does not derive expiry from current configuration, and does not expire
    automatically; targeted expiry evaluation returns diagnostic `action="none"`, `status="working"`,
    leaving authoritative state untouched.
  - Fencing epoch remains strictly unchanged during acknowledged claim expiry and recovery resolution;
    only a subsequent successful pull-claim creates the next fencing epoch.
  - Privileged recovery resolution (`POST /api/tasks/{task_id}/resolve-expired-claim`) is restricted to
    callers with the `recovery_operator` capability and currently supports `disposition="restore_claimable"`,
    which safely restores the prior claimable status (`pending` or `resumable`) without incrementing the fence.
  - Child claim timeout (`claim_timed_out` terminal outcome) is materialized atomically when a pending child's
    `child_claim_deadline` passes without an active claim (`now > child_claim_deadline`). Before or at the deadline
    (`now <= child_claim_deadline`), expiry evaluation returns `action="none", status="pending"` with zero mutations,
    preserving child claimability and parent `waiting_for_children` status.
  - Full claim-timeout replay consistency: An exact `claim_timed_out` replay succeeds only when the entire canonical
    projection remains internally consistent (child status `claim_timed_out`, canonical `TerminalOutcome` matches,
    no `TaskResult`, no active claim, child lineage and parent children membership valid, continuation latest == 1,
    continuation v1 matches, projection marker binds exact child, parent, outcome, and continuation version, and parent
    status is exactly `resumable`). Any missing or corrupted projection invariant fails closed as conflict or corruption
    with zero writes and zero hints emitted.
  - Targeted task-specific expiry evaluation is integrated directly into atomic claim attempts and task
    result/status access, avoiding full-database scans while preventing untrusted callers from triggering
    privileged recovery.
* **Resumed Continuation Execution and Failure Classification**:
  - Resumed continuation executions preserve meaningful failure classification: exhaustion of all providers
    via `AllInferenceProvidersFailedError` maps to `PROVIDER_UNAVAILABLE`, while missing/corrupt sealed primary
    evidence, unsupported continuation contexts, or internal errors map to `EXECUTION_FAILED`.
  - Raw exception details remain strictly local to the agent runtime and are never submitted to the orchestrator.
* **Turn-Aware Telemetry**: `InferenceExecutionTelemetry` incorporates authoritative turn identity
  fields (`assignment_id`, `turn_id`, `execution_kind`, `continuation_version`, and `attempt_index`),
  preserving fine-grained operational observability across multi-turn task lifecycles. Task identity
  (`task_id`) is carried by the enclosing event (`InferenceAttemptEvent`) or projected task history,
  rather than being duplicated within the sanitized execution telemetry contract itself.

---

## 19. End-to-End Delegation, Child Execution, and Cross-Instance Resumption (Issue #224)

Issue #224 serves as the final validation gate for multi-agent delegation, establishing end-to-end operational cohesion across the Research Agent, Analysis Agent, and authenticated Orchestrator boundaries, governed by ADR-0006, ADR-0007, and `docs/testing-strategy.md`.

* **Delivery Transport, Assignment Lifecycle, and Delegation Decoupling**:
  - `TASK_DELIVERY_MODE` controls task transport: `legacy_push` (default) vs `authenticated_claim`.
  - Under `legacy_push`, full `TaskRequested` payloads are published directly to agent capability queues (`agent.tasks.general`, `agent.tasks.research`, `agent.tasks.analysis`).
  - Under `authenticated_claim`, non-secret `WakeUpHint` notifications are published to hint queues (`agent.hints.research`, `agent.hints.analysis`), requiring agents to claim the turn and load authoritative inputs via governed endpoints.
  - **Atomic Lifecycle Security Configuration**:
    - `RUNTIME_CREDENTIAL_PEPPER`, `ASSIGNMENT_PROOF_PEPPER`, and `RUNTIME_PRINCIPALS_JSON` form a strictly atomic configuration group.
    - Completely absent lifecycle configuration is supported under `TASK_DELIVERY_MODE="legacy_push"`, where the system operates in pure legacy task submission and queue delivery mode with assignment lifecycle and delegation surfaces disabled.
    - Lifecycle environment variables must either all be omitted or all contain valid nonempty values; explicitly empty or whitespace-only values are invalid and fail startup.
    - Supplying a partial or malformed lifecycle configuration in either delivery mode fails startup closed; the system never silently downgrades to unconfigured legacy mode.
    - Every configured principal in `RUNTIME_PRINCIPALS_JSON` requires an explicit, non-empty `bound_agent_id`. Principal identity (`principal_id`) and agent identity (`bound_agent_id`) are not interchangeable, and no fallback binds `principal_id` as `bound_agent_id`.
  - **Assignment Lifecycle Availability (`assignment_lifecycle_configured`)**: Root task claim (`POST /api/tasks/claim`), assignment delivery acknowledgement (`POST /api/assignments/{assignment_id}/acknowledge`), fenced turn completion (`POST /api/tasks/{task_id}/completion`), and trusted operator recovery/expiry evaluation (`POST /api/tasks/{task_id}/evaluate-expiry`, `POST /api/tasks/{task_id}/resolve-expired-claim`) are enabled whenever the atomic lifecycle security group is completely and validly configured. This allows existing runtimes (Worker, Research, Analysis) consuming root tasks from legacy pushed queues to use the authoritative assignment lifecycle and fenced completion boundaries.
  - **Executable Delegation Enablement (`executable_delegation_enabled`)**: Multi-agent delegation surfaces—artifact staging (`POST /api/tasks/{task_id}/artifacts`), delegation proposal acceptance (`POST /api/tasks/{task_id}/delegations`), delegated-child task input reading (`GET /api/tasks/{task_id}/input`), and resumed continuation context reading (`GET /api/tasks/{task_id}/continuation-context`)—strictly require `TASK_DELIVERY_MODE="authenticated_claim"` in addition to valid runtime credentials and principals. In `legacy_push` mode, all delegation endpoints return HTTP 503 and perform zero mutation, ensuring that valid credentials alone do not accidentally enable child delegation.
* **Research Turn Execution & Delegation Coordination**:
  - `ResearchDelegationCoordinator` is an injectable production seam governing the initial turn branching decision (`complete_locally` vs `delegate_analysis`).
  - The production runtime default is strictly `complete_locally`. No prompt heuristic, autonomous policy, or automatic delegation trigger is enabled in production.
  - Issue #224 validation tests explicitly inject `delegate_analysis` to execute and validate the complete multi-agent lifecycle across production seams.
  - Enabling authenticated claim deployment (`TASK_DELIVERY_MODE=authenticated_claim` with valid credentials) makes the end-to-end delegation and resumption lifecycle available to the runtime, but does not change the fail-closed `complete_locally` default.
  - When `complete_locally` is selected (default), the Research Agent completes the turn directly through the universal fenced completion boundary without creating children.
  - When `delegate_analysis` is selected, the Research Agent runs primary research execution, retains primary evidence, stages a sealed parent `StageArtifact` (`artifact_type="research_material"`, `sealed=True`), submits a single `DelegationProposal` to `analysis`, publishes an `agent.idle` event ("Yielded turn for delegation"), logs the yield, and immediately returns to its polling loop without completing the parent turn or waiting synchronously for child completion.
  - Parent turn yield atomically retires the parent's active claim and transitions parent status to `waiting_for_children`.
* **Parent Executor-Slot Invariant**:
  - Upon yielding for delegation, the parent task holds no active claim in the authoritative store.
  - The executing agent instance (`research-agent-1`) is immediately freed to claim and process other independent tasks. The executor slot is never held or blocked during child execution.
* **Governed Child Task Input Read (`GET /api/tasks/{task_id}/input`)**:
  - Analysis children load authoritative `TaskInput` exclusively through an authenticated Orchestrator boundary.
  - Enforces Bearer authentication mapped to an active principal authorized for capability `analysis` and bound to the claiming agent identity.
  - Strictly requires `X-Assignment-Proof` header verifying against the active claim's stored proof digest.
  - Requires the active claim to be in `acknowledged` state with `execution_kind="delegated_child"` and valid fencing epoch.
  - Returns immutable `TaskInput` v1 containing the prompt and created timestamp; plaintext proofs, tokens, and parent internals are never returned.
* **Analysis Agent Execution & Queue Fairness**:
  - The Analysis Agent bus consumes signals by alternating popping precedence between `agent.hints.analysis` and `agent.tasks.analysis`, preventing hint bursts from starving direct task queues.
  - When a `WakeUpHint` is dequeued, the agent validates the hint (`task_id` present, `capability="analysis"`, `execution_kind="delegated_child"`), claims the child task turn, acknowledges assignment delivery, reads child `TaskInput` via the governed endpoint, executes `AnalysisProcessor`, and submits fenced turn completion via `POST /api/tasks/{child_id}/completion`.
* **Three Validated Child Outcomes & Parent State Transitions**:
  1. **Completed Child (`completed`)**:
     - Child submits `completed_result`. The orchestrator atomically records the canonical result, marks child terminal status as `completed`, transitions the parent task to `resumable`, and emits a non-secret wake-up hint to `agent.hints.research`.
  2. **Failed Child (`failed`)**:
     - Child processing fails and submits an allowlisted `failure_code` (e.g., `EXECUTION_FAILED`). The orchestrator atomically records the failure outcome, transitions parent status to `resumable`, and emits a wake-up hint to `agent.hints.research`.
  3. **Claim-Timed-Out Child (`claim_timed_out`)**:
     - If the child is not claimed before `child_claim_deadline`, atomic expiry evaluation (via `EvaluateExpiry` use case or targeted read hook) transitions child status to `claim_timed_out`, transitions parent status to `resumable`, and emits a wake-up hint to `agent.hints.research`.
* **Cross-Instance Research Resumption**:
  - Resumption is completely decoupled from initial agent worker affinity. A different agent instance (`research-agent-2`) claims the resumed parent turn with `execution_kind="resumed_continuation"` and `expected_continuation_version=1`.
  - Claiming the resumed turn increments the parent fencing epoch to 2, permanently retiring and invalidating all proofs and tokens from turn 1 (`research-agent-1`).
  - `research-agent-2` acknowledges assignment delivery and loads governed `ResumedContinuationContext`.
  - If the child task succeeded, the agent synthesizes a comprehensive final report combining primary sealed evidence and specialist analysis findings.
  - If the child task failed or timed out, the agent synthesizes a degraded final report based on primary sealed research evidence, explicitly noting that specialist analysis was unavailable.
  - The resumed turn completes fenced via `POST /api/tasks/{parent_id}/completion`, transitioning the parent task to `completed`.
* **Single-Node Redis Atomicity & Persistence**:
  - All multi-agent transitions (`claim_task`, `stage_artifact`, `accept_delegation_proposal`, `complete_turn`, `transition_expired_claim`) execute as atomic single-node Redis Lua scripts.
  - Replays, concurrent claims, stale fences, and expired leases are resolved atomically without distributed locks or partial state writes.
  - Durable state is persisted across container lifecycle restarts via append-only persistence (`--appendonly yes`).
* **Artifact Staging Proof Normalization**:
  - `POST /api/tasks/{task_id}/artifacts` strictly requires the assignment proof in the `X-Assignment-Proof` HTTP header.
  - `StageArtifactInput` enforces `model_config = {"extra": "forbid"}` and strictly forbids `assignment_proof` within the JSON body, preventing secret smuggling and matching the security posture of `/delegations` and `/completion`.
* **Bounded Delegation Authority & Non-Root Delegation Containment**:
  - Under ADR-0006 (Items 8, 19) and ADR-0007 (Decision 8), delegation authority is bounded and non-transferable: delegation grants are issued exclusively to eligible initial Research root assignments (`lineage.is_root`).
  - Delegated-child turn claims (`execution_kind="delegated_child"`) receive no delegation authority (`delegation_grant_id=None`).
  - Non-root delegation proposals therefore fail closed at the authoritative missing-grant boundary (`TaskNotClaimableError: Active assignment has no delegation grant`, HTTP 409).
  - Depth > 1 execution is structurally unreachable; zero grandchild, continuation, hint, fence, or wave mutation occurs.
* **Multi-Turn Telemetry & Zero Secret Leakage**:
  - Turn-aware telemetry records distinct turn IDs, assignment IDs, continuation versions, and execution kinds (`initial`, `delegated_child`, `resumed_continuation`) without collision across multiple turns. Attempt indices reset to 0 independently for each turn.
  - Plaintext assignment proofs, Bearer tokens, and cryptographic peppers travel only in HTTP request headers; they are never persisted to Redis keys, hashes, lists, sets, or streams, and never serialized into event payloads or terminal outcomes.

---

## 20. v0.6.0 Governed Collaboration and Reachability Boundaries (Issue #280)

This section summarizes the v0.6.0 architecture as one picture. It does not replace the issue-specific
sections above or the Accepted ADRs (ADR-0006, ADR-0007, ADR-0011 through ADR-0015), which remain authoritative.

### 20.1 Layer model

| Layer | What it contains | Authority |
| :--- | :--- | :--- |
| **Harness and demonstration** | Prototype Console, deterministic E2E tests, live Compose tests, operator scripts. | None. It submits tasks and observes results through public contracts. |
| **Execution** | Worker, Research Agent instances, the Analysis Agent. | Runtimes perform bounded turns. They claim, acknowledge, read input, stage artifacts, propose delegation, and submit fenced completion. They never write lifecycle state directly. |
| **Orchestration and control plane** | Orchestrator use cases and the Redis Lua transitions behind them. | Sole owner of lifecycle truth: dispatch, claim, fencing, delegation acceptance, barrier resolution, expiry, recovery, and terminal outcomes. |
| **Observability** | `agent.events`, inference and tool telemetry, the authenticated execution-trace projection, the collaboration projection. | Explains what happened. It never changes lifecycle truth. |

### 20.2 Identity model in plain language

- **Task**: one unit of work, identified by a task ID. Root tasks come from a user; child tasks come from an accepted delegation.
- **TaskInput**: the immutable, versioned input for a task (prompt and artifact references). Runtimes read it through a governed endpoint.
- **Execution kind**: what a turn is: `initial`, `delegated_child`, or `resumed_continuation`.
- **Required capability**: the authoritative capability (`general`, `research`, `analysis`) a task needs. Runtime advertisements cannot override it.
- **Assignment**: the platform's record that one runtime principal and bound agent may execute one turn of one task.
- **Claim**: the active, fenced binding of an assignment to a task. A claim is first `claimed_unacknowledged`, then `acknowledged` once the runtime confirms delivery.
- **Assignment proof**: a per-assignment secret returned once to the claiming runtime and sent only in the `X-Assignment-Proof` header. Only its digest is stored.
- **Fencing epoch**: a per-task counter incremented by each successful claim. Writes carrying an older epoch are rejected.
- **Continuation**: the durable record that a parent yielded and what it is waiting for (v1: one child; v2: a delegation wave).
- **Delegation proposal**: a parent turn's bounded request to create child work, validated against its delegation grant.
- **Delegation wave**: a set of two or more children accepted atomically under one barrier policy (`WAIT_ALL` or `PARTIAL`).
- **Barrier resolution**: the platform's immutable decision about a wave: `SATISFIED`, `UNSATISFIABLE`, `TIMED_OUT`, or `CANCELLED`.
- **Recovery decision**: an operator's immutable decision for a `recovery_required` task (currently only `restore_claimable`).
- **TaskResult**: the canonical output of a completed turn.
- **TerminalOutcome**: the canonical record that controls whether a task ended `completed` or `failed` (and, for children, `claim_timed_out`).

### 20.3 Authoritative versus derived state

| State | Classification | Role |
| :--- | :--- | :--- |
| Status, lineage, input, claim, fence, continuation, wave, resolution, recovery, outcome, and result records | Authoritative | Lifecycle truth. Every transition is an atomic Lua script that validates these records first. |
| `task.claimable_v1:{capability}` | Derived | Claimable membership. |
| `task.claimable_sequence_v1:{capability}` | Derived | Ordering sequence for claimable membership. |
| `task.pending_dispatch_v1:{capability}` | Derived active index | Roots accepted but not yet dispatched. |
| `task.delivery_expiry_v1:{capability}` | Derived active index | Claims that are not yet acknowledged, by delivery deadline. |
| `task.pending_dispatch_record_v1:*`, `task.delivery_expiry_record_v1:*` | Retained immutable evidence | What was recorded when the index entry was created. |
| `agent.tasks.*`, `agent.hints.*` | Queues and wake-up hints | Best-effort delivery signals. They may be lost, duplicated, or stale. |
| `agent.events` | Observational | Agent events for the console activity stream. |
| Inference/tool telemetry and the execution trace | Observational | Bounded explanation of execution. |

Rules that hold in v0.6.0:

- Membership is discoverability, not authority. A claim always revalidates authoritative state.
- Retained records do not establish active reachability; only the active index entry does.
- Missing derived membership does not block a valid authoritative claim by task ID.
- Skipping a bounded number of stale members is race tolerance, not repair.
- Malformed or conflicting authoritative or active-index records fail closed.
- Events and telemetry explain lifecycle transitions but never change them.

### 20.4 Failure and recovery boundaries

- **Dispatch failure**: a root task is registered as `pending_dispatch`, then dispatched to `pending`. If dispatch fails before commit, the task becomes `dispatch_failed`. Dispatch is at-least-once: if the dispatch commits and the response is then lost, the request fails outwardly, but the committed `pending` task is not relabeled `dispatch_failed` and remains claimable. There is no exactly-once guarantee.
- **Claim timeout**: a pending child not claimed by its `child_claim_deadline` becomes terminal `claim_timed_out`.
- **Delivery expiry**: a `claimed_unacknowledged` claim past its delivery lease returns the task to its prior claimable status (`pending` or `resumable`) without incrementing the fence.
- **Execution expiry**: an `acknowledged` claim past its execution lease moves the task to `recovery_required`. Nothing is retried automatically.
- **`recovery_required` → `restore_claimable`**: a `recovery_operator` records an immutable recovery decision that restores the prior claimable status. The next claim increments the fence.
- **Wave timeout**: a wave whose deadline passes resolves as `TIMED_OUT`. Unfinished children are closed as residuals (`ended / barrier_resolved`), and the parent becomes `resumable` so it can synthesize what did complete.
- **Cancellation**: a `wave_cancel_operator` can cancel an unresolved wave. The wave resolves as `CANCELLED`, unfinished children are closed as residuals, and the parent ends as terminal `cancelled` without a resumed turn.
- **Barrier resolution**: once the barrier policy is decided (`SATISFIED` or `UNSATISFIABLE`), the platform resolves the wave and makes the parent `resumable`.
- **Terminal completion and failure**: a fenced completion writes the canonical `TerminalOutcome` (and `TaskResult` when completed) atomically and retires the claim.
- **Concurrent transitions**: if a concurrent transition, such as completion, consumes a claim while an expiry hook is evaluating it, the hook leaves state unchanged and reports the current status. The internal result stays `ClaimNotFoundError`.
- **Strict v1 timeout replay versus v2**: for a single-child (continuation v1) parent, an exact `claim_timed_out` replay succeeds only while the whole canonical projection is consistent. After the parent progresses, replay fails closed as a conflict with zero writes. For wave children (continuation v2), a replay after the wave resolved is reported as `WaveAlreadyResolvedError`, which expiry hooks treat as a no-op.
- **Outward failure shape**: supported routes fail closed with HTTP 500 and never return internal exception text, credentials, assignment proofs, or Redis keys. Internal exception types differ by route: some map corruption to a fixed safe JSON body, others return the framework's generic 500 body. v0.6.0 does not unify the body shape.

### 20.5 Collaboration

1. A Research parent's initial turn decides, via the deployment-selected `RESEARCH_DELEGATION_MODE`, to delegate bounded child work.
2. The parent stages sealed research material and proposes a wave. The platform accepts the children atomically.
3. The parent yields: its claim is retired and it becomes `waiting_for_children`. It does not hold an executor slot while it waits.
4. Children contribute results or failures through their own fenced completions. They cannot change parent state directly.
5. The platform resolves the barrier and makes the parent `resumable`.
6. The parent resumes as a new fenced turn (`resumed_continuation`, a new fencing epoch) and synthesizes the authoritative child contributions.

The current Compose deployment runs one Analysis runtime (`analysis-agent-1`). Children of one wave are governed
independently but may execute sequentially rather than simultaneously.

### 20.6 Issue #281 and #282 boundaries

v0.6.0 maintains reachability metadata atomically across lifecycle transitions. It does **not** activate:

- capability-level pull;
- runtime index readers (no production reader uses these indexes);
- candidate pagination or fairness;
- stale-member pruning;
- background scanning, recovery scheduling, or reconciliation/repair;
- startup activation;
- cleanup of retained records needed before activation;
- unrestricted redispatch;
- pull-request idempotency.

Issue #281 owns activation and the controlled clean-state cutover required by ADR-0015. Pending tasks created before
membership existed have no membership and must be handled during that cutover. Issue #282 owns final adverse acceptance.

### 20.7 Known reliability boundary

While runtime discovery is inactive, liveness is not guaranteed. A lost wake-up hint, a lost claim response, a
`restore_claimable` without a new hint, or a restart discovery gap can strand work: it stays durable and correct but
nothing picks it up. Authoritative state, fencing, and safety remain intact. Issue #281 owns discovery and recovery activation.

### 20.8 Public trace boundary

The Prototype Console shows the authoritative collaboration lifecycle and child contributions through
`GET /api/tasks/{task_id}/collaboration`. The full execution trace is available only through the authenticated
`GET /api/tasks/{root_task_id}/trace` API, which requires a principal with the `trace_reader` capability. v0.6.0 does
not provide the full Execution Story or execution-tree interface.
