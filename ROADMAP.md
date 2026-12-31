# Tiny Agent Lab Roadmap

## Roadmap Principle

**Versions represent demonstrated platform capabilities, not the amount of code written.**

Tiny Agent Lab follows a capability-oriented development roadmap.

A version milestone is reached when the associated capability works end-to-end, is tested, and can be demonstrated through the platform. Individual implementation details may change as the architecture evolves.

The roadmap is intentionally flexible. Capabilities may move between milestones when experimentation shows that a different sequence produces a stronger architecture. Descriptions of v0.7.0 and later milestones are planning direction, not fixed promises.

---

# v0.1.0 — Foundation

**Status: Complete**

### Goal

Establish the basic autonomous-agent platform architecture and prove that independently running services can exchange tasks and operational state.

### Capabilities

- Clean Architecture foundation
- Containerized services using Docker Compose
- Orchestrator service
- General Worker service
- Redis messaging
- Task submission
- Basic task execution
- Agent operational events and state
- Initial browser dashboard
- Home server deployment foundation
- Secure tunnel deployment foundation

### Demonstrated Flow

User → Orchestrator → Redis → Worker → Completion

### Milestone Outcome

The platform can receive a task, route the work through its messaging infrastructure, execute it using a worker, and expose operational state.

---

# v0.2.0 — Specialized Autonomous Agent

**Status: Complete**

### Goal

Demonstrate that the platform can automatically delegate useful work to an independently deployable specialist agent.

### Capabilities

- Independent Research Agent service
- Automatic capability classification
- GENERAL and RESEARCH task routing
- Capability-specific Redis queues
- Pluggable ResearchExecutor abstraction
- Grounded public-web research
- Tavily research adapter
- Pluggable InferenceProvider abstraction
- Cloudflare Workers AI synthesis
- Grounded evidence preservation
- Persistent task results
- Task result retrieval API
- Agent capability registration
- Observable provider metadata
- Agent operational event stream
- Prototype Console
- Human-readable research results with sources
- Cross-machine development workflow
- Home server deployment

### Demonstrated Flow

User
→ Orchestrator
→ Capability Routing
→ Research Agent
→ Grounded Retrieval
→ Inference / Synthesis
→ Persistent Result
→ Prototype Console

### Milestone Outcome

A user can submit a natural-language research goal without selecting an agent manually.

The platform identifies the required capability, delegates the work to the Research Agent, gathers public evidence, synthesizes the evidence through a replaceable inference provider, persists the result, and presents the completed answer through the browser console.

---

# v0.3.0 — Dynamic Orchestration

**Status: Complete**

### Goal

Move from configured agent routing toward runtime capability-driven orchestration.

### Capabilities

- Runtime capability discovery
- Orchestrator awareness of registered capabilities
- Agent availability awareness
- Capability-based agent selection
- Routing based on registered capabilities rather than assumed topology
- Improved task lifecycle state
- Routing decision observability
- Better agent failure handling
- Source-quality awareness for research
- Prototype Console visualization of routing decisions

### Demonstrated Flow

Task
→ Determine Required Capability
→ Query Capability Registry
→ Identify Available Agent
→ Delegate
→ Observe Execution

### Milestone Outcome

The orchestrator can discover which currently registered agent provides a requested capability and use that information when selecting where work should be executed.

---

# v0.4.0 — Resilient Multi-Provider Inference

**Status: Complete**

### Goal

Allow agents to use different inference resources without becoming dependent on a single model provider or execution environment.

### Capabilities

- Multiple InferenceProvider adapters
- Cloud inference
- Lightweight local inference experiments
- Higher-performance local inference
- Provider availability monitoring
- Provider-selection policy
- Graceful provider fallback
- Basic workload/resource awareness
- Inference telemetry
- Configurable provider priorities

### Architecture

InferenceProvider
├── Cloud Provider
├── Lightweight Local Provider
├── High-Performance Local Provider
└── Future Providers

### Milestone Outcome

The application layer requests inference as a capability while infrastructure determines where that inference should execute.

---

# v0.5.0 — Tool-Using Agents

**Status: Released**

### Goal

Allow agents to use discoverable tools instead of being limited to integrations explicitly embedded into each agent implementation.

### Capabilities

- Tool abstraction
- Tool registry
- Tool capability metadata
- MCP client experimentation
- MCP tool discovery
- Multiple tools available to a specialist agent
- Tool-selection behavior
- Tool execution telemetry
- Tool permission boundaries
- Failure handling for unavailable tools

### Demonstrated Flow

Agent Goal
→ Determine Required Tool
→ Discover Available Tools
→ Select Tool
→ Execute
→ Observe Result
→ Continue Work

### Milestone Outcome

Agents can select and invoke tools through standardized capability boundaries rather than requiring each integration to be permanently embedded into an agent.

---

# v0.6.0 — Multi-Agent Collaboration

**Status: Released** as [v0.6.0](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/releases/tag/v0.6.0).

### Goal

Allow multiple specialist agents to contribute independently to a larger goal.

### Capabilities

- Agent-to-agent task delegation from a Research parent to Analysis children
- Parent/child task relationships with platform-governed lineage and bounded delegation authority
- Bounded delegation waves with authoritative barrier outcomes (`SATISFIED`, `UNSATISFIABLE`, `TIMED_OUT`, `CANCELLED`)
- A parent that yields while children run and resumes as a new fenced turn
- Authoritative aggregation of structured child contributions into the resumed synthesis
- Authenticated cross-agent execution-trace API
- Collaboration Lifecycle visibility in the Prototype Console
- Reachability metadata maintained atomically across lifecycle transitions, not yet read at runtime (activation is Issue #281)

Delegation is selected by deployment configuration (`RESEARCH_DELEGATION_MODE`), not by a planner. The current deployment has one Analysis runtime, so children of one wave may execute sequentially rather than in parallel. No new specialist service type was added in v0.6.0.

### Demonstrated Flow

Goal
→ Orchestrator
→ Research Agent (initial turn)
→ Delegation Wave
→ Analysis Children
→ Barrier Resolution
→ Research Agent (resumed turn)
→ Final Result

### Milestone Outcome

A task can require multiple specialist capabilities and the platform can coordinate those specialists into one observable execution.

### Known Boundaries

- Runtime discovery and recovery activation (capability-level pull, index readers, delivery-lease recovery) belong to Issue #281 after v0.6.0. Until then, a lost wake-up hint or claim response can strand durable work.
- The full Execution Story / execution-tree interface is not part of v0.6.0.

---

# v0.6.5 — Execution Story Operator Slice

**Status: Deployed to production on 2026-12-30.** Tagged `v0.6.5`; published as an immutable [GitHub release](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/releases/tag/v0.6.5).

### Goal

Let an authorized operator read, after the fact, what a collaborative task recorded, without inferring what was not recorded.

### Capabilities

- Authenticated `trace/v2` structural projection of a root task
- Authenticated `execution-story/v1`, a closed-template account built on the server from that projection
- An offline reader, run from a repository checkout, for a saved story file
- UTC timestamps and narrow-screen layout improvements in the Prototype Console

### Known Boundaries

- Both routes require a `trace_reader` principal. There is no anonymous or public story access.
- There is no story viewer in the Prototype Console and no execution tree.
- In the demonstration wave, the three Analysis children can return identical reports: the deterministic analyzer does not use a child's stated intent.

### Validation Status

- **Repository:** test suites, CI and CodeQL.
- **Pre-production:** soak accepted on 2026-12-28, with the [accepted exceptions](release/acceptances/20261225-5efd92682a47-r51729470555.json).
- **Production:** deployed on 2026-12-30 and accepted by the maintainer ([#351](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/issues/351)).
- **Not validated:** rolling back to v0.6.0, recovery from failures, and browser usability.
- **Publication:** the [GitHub release](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/releases/tag/v0.6.5) was published on 2026-12-31 (UTC).

The [release notes](docs/releases/v0.6.5.md) give the complete list of limitations and the details.

### Version Number

v0.6.5 is a feature release with a patch number. This is a deliberate, one-time exception to the [Versioning Policy](#versioning-policy): it delivers one slice of the Execution Story, and v0.7.0 stays reserved for Planning and Multi-Step Work.

---

# After v0.6.5 — Remaining Execution Story Work

**Status: Not yet allocated to a milestone**

The execution-tree view of what a collaborative task did is not built. Issue #281 (runtime discovery and recovery activation) is also outstanding.

Planning and Memory remain planned capabilities. The allocation of the remaining Execution Story and hardening work across v0.7.0–v1.0.0 has not been decided. The milestone descriptions below remain planning direction, not fixed promises.

---

# v0.7.0 — Planning and Multi-Step Work

**Status: Planned**

### Goal

Allow the platform to determine how a complex goal should be accomplished, not only which agent should receive it.

### Target Capabilities

- Planning abstraction
- Multi-step plans
- Task dependencies
- Sequential execution
- Conditional execution
- Evaluation between steps
- Retry behavior
- Replanning
- Human approval points
- Execution guardrails
- Plan visualization

### Target Flow

Goal
→ Create Plan
→ Execute Step
→ Evaluate
→ Continue / Retry / Replan
→ Complete Goal

### Milestone Outcome

The platform can execute structured, multi-step work while preserving visibility into why each action occurs.

---

# v0.8.0 — Memory and Knowledge

**Status: Planned**

### Goal

Allow agents to retain and retrieve useful context across tasks while maintaining clear lifecycle and provenance boundaries.

### Target Capabilities

- Short-term working memory
- Cross-task contextual memory
- Knowledge retrieval
- Long-term memory where justified
- Semantic retrieval where justified
- Memory provenance
- Memory lifecycle management
- Scope isolation
- Forget/delete semantics
- Context-window management

### Architectural Principle

Memory technology will be introduced only when demonstrated use cases require it.

A vector database or similar technology is not considered a prerequisite for autonomous-agent architecture.

### Milestone Outcome

Agents can safely reuse relevant previous knowledge without requiring users to repeat all context for every task.

---

# v0.9.0 — Hardened Generic Prototype

**Status: Planned**

### Goal

Stop expanding capabilities temporarily and harden the complete generic platform.

### Target Capabilities

- Feature stabilization
- Security review
- Secret-management improvements
- Failure recovery
- Retry policies
- Improved observability
- GitHub Actions CI
- Automated quality checks
- Deployment automation
- Configuration cleanup
- End-to-end regression testing
- Provider failure simulation
- Tool failure simulation
- Contributor documentation
- Architecture documentation
- Demo scenarios
- Prototype Console polish
- Installation and setup documentation

### Development Policy

**Feature freeze.**

The goal of v0.9.0 is not to introduce another major architectural capability. The goal is to make the capabilities already present reliable, understandable, repeatable, and demonstrable.

### Milestone Outcome

The platform is ready for broader demonstration, experimentation, and contribution without requiring intimate knowledge of its development history.

---

# v1.0.0 — Stable Generic Autonomous-Agent Platform

**Status: Future**

### Goal

Graduate the project from experimental prototype to a stable generic autonomous-agent platform.

### Graduation Criteria

The platform must be:

- Stable
- Reproducible
- Documented
- Testable
- Observable
- Secure enough for its intended demonstration environment
- Installable by someone other than the original developer
- Extensible through documented capability boundaries
- Demonstrable without developer-only command sequences
- Independent of any single inference provider, research provider, tool vendor, or specialist agent

### Target Architecture

User / Console
→ Orchestrator
→ Capability Registry
→ Planning / Routing
→ Specialist Agents
→ Tools
→ Inference Providers
→ Knowledge / Memory
→ Results / Observability

### Milestone Outcome

Tiny Agent Lab provides a stable framework for demonstrating and experimenting with autonomous-agent patterns using interchangeable agents, tools, and inference providers.

---

# Versioning Policy

Tiny Agent Lab uses capability-oriented semantic versioning.

## Minor Releases

A minor release represents a new demonstrated platform capability.

Examples:

- `0.2.0` — Specialized autonomous agent
- `0.3.0` — Dynamic orchestration
- `0.4.0` — Multi-provider inference

Minor versions do **not** increase simply because significant amounts of code were added.

## Patch Releases

Patch versions represent fixes or improvements that do not introduce a new architectural capability.

Examples:

- `0.2.1` — Fix synthesis truncation
- `0.2.2` — Fix Prototype Console formatting
- `0.2.3` — Improve provider error handling

Exception: `0.6.5` adds a feature (the Execution Story operator slice) under a patch number. It is deliberate and does not change this policy for later releases.

## Major Release

`1.0.0` represents the point at which the generic autonomous-agent platform is considered stable enough to be installed, understood, extended, and demonstrated without relying on the project's development history.

---

# Current Position

**Repository version: v0.6.5 — Execution Story Operator Slice (in production)**

**Latest published release: v0.6.5 — Execution Story Operator Slice**

Completed:

Foundation
→ Specialized Research Agent
→ Grounded Retrieval
→ Pluggable Inference
→ Real AI Synthesis
→ Persistent Results
→ Observable Capabilities
→ Prototype Console
→ Dynamic Orchestration
→ Resilient Multi-Provider Inference
→ Tool-Using Agents
→ Multi-Agent Collaboration
→ Execution Story operator slice (v0.6.5)

Planned next:

**v0.7.0 — Planning and Multi-Step Work.** The execution-tree view and Issue #281 remain outstanding and are not yet allocated to a milestone. This is planning direction, not a fixed promise.
