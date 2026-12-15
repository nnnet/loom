---
description: "ClickHouse Loom use cases: memory linked to code, a code index, document search, decisions, shared agents, runs, team namespaces, and Loom Lite."
---

# Use cases

Each page answers one question people and agents ask when they look for a tool: what ClickHouse Loom
does for that need and where to start.

| Need                                                                                                     | Page                                                                                |
| -------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Memory across sessions and tools for coding agents and other AI agents                                   | [Agent memory](agent-memory.md)                                                     |
| Add persistent memory to an agent application                                                            | [Python SDK tutorial](../getting-started/first-agent.md)                            |
| Share memory with namespace grants and separately scoped credentials                                     | [Team memory access](../features/namespaces-and-sharing.md#membership-and-grants)   |
| Set retention rules and verify an agent-memory erasure                                                   | [Retention and erasure](../features/memory/retention-and-erasure.md)                |
| Internal docs search linked to code                                                                      | [Document search](document-search.md)                                               |
| Turn sources and agent lessons into reusable knowledge                                                   | [Knowledge factory](knowledge-factory.md)                                           |
| Reuse procedures and review their outcomes                                                               | [Procedural memory](../features/memory/procedures-and-learnings.md)                 |
| Move shared agent memory as Markdown                                                                     | [Memory portability](../features/integrations/okf.md#test-agent-memory-portability) |
| A code index and code intelligence for coding agents                                                     | [Code index](code-intelligence.md)                                                  |
| ClickHouse Loom versus code index and code graph tools                                                   | [Code index and code graph tools](../guides/best-code-index-for-coding-agents.md)   |
| Answer repository questions from a bot without a local checkout                                          | [Repository Q&A](../guides/repository-questions.md)                                 |
| What the code index gives per language (C++, Python, TypeScript, Go, Rust, Java, C#, PHP, Kotlin, Swift) | [Code index by language](code-intelligence-by-language.md)                          |
| Detecting stale memories after code changes                                                              | [Memory linked to code](memory-linked-to-code.md)                                   |
| Recording engineering decisions for coding agents                                                        | [Decisions](decisions.md)                                                           |
| Several people and their agents, each with a token                                                       | [Team namespaces](team-namespaces.md)                                               |
| A local memory server with no Docker (coming soon)                                                       | [Loom Lite](loom-lite.md)                                                           |
| Lower model cost for coding agents                                                                       | [Coding-agent cost](coding-agent-cost.md)                                           |
| Software-factory memory and handoffs between implementation and review agents                            | [Software factory memory](multi-agent.md)                                           |
| See and coordinate parallel coding agents on one repository                                              | [Parallel coding agents](parallel-coding-agents.md)                                 |
| Hand work to another agent through a durable task inbox (experimental API)                               | [Task inboxes](../features/tasks-and-decisions.md#task-inbox)                       |
| Memory, recall, audit and erasure for autonomous agents                                                  | [Autonomous agents](autonomous-agents.md)                                           |
| Inspect agent runs, memory provenance, request latency and model costs                                   | [AI agent observability](runs-and-pr-history.md#observe-an-ai-agent-run)            |
| Agent session and run history linked to pull requests                                                    | [Runs and PR history](runs-and-pr-history.md)                                       |
| Self-hosted agent memory on ClickHouse, with Docker or Kubernetes                                        | [Self-hosted on ClickHouse](self-hosted-clickhouse.md)                              |
| Compare memory tools for coding agents, and when another tool fits                                       | [Comparison](../guides/compare-coding-agent-memory.md)                              |
| Memory for several coding agents on one codebase                                                         | [Several agents, one codebase](../guides/best-memory-for-multiple-agents.md)        |

[When Loom does not fit](../getting-started/overview.md#when-it-does-not-fit) lists the
needs another tool serves better.
