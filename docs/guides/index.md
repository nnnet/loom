---
title: Guides
description: Choose AI software factory tools, evaluate shared agent memory, and follow Loom workflows for repository questions and source-backed knowledge.
seo:
  title: Guides for agent memory and software factory tools
---

# Guides

Choose a task to connect an agent, put shared context to work, or evaluate a workflow.

## Connect and grant access

- [Connect an agent](../getting-started/connect-a-coding-agent.md) through a plugin or MCP.
- [Add ClickHouse Loom to AGENTS.md and CLAUDE.md](../features/integrations/agent-instructions.md).
  Paste the block a repository's instruction file should carry.
- [Set up tokens and grants](tokens-and-grants.md) for the namespaces each client needs.
- [Index an org's repositories for its members](code-index-for-an-org.md), so each
  member's coding agent reads them with the token it already holds.
- [Choose retrieval scope from the audience](audience-scoped-retrieval.md), so a reply
  in a shared conversation draws only on what its readers may see.

## Put Loom to work

- [Import chat history](import-chat-history.md). Copy an account export or a local
  session file onto the conversation plane, then search it.
- [Use Loom with Claude Code auto memory or Codex memories](use-loom-with-native-memory.md).
  Keep both, or import the notes into Loom and switch the client's memory off.
- [Pass decisions between coding and review agents](../use-cases/multi-agent.md).
  Give the next session the decision, source revision, and checks it needs.
- [Coordinate parallel coding agents on one repository](../use-cases/parallel-coding-agents.md).
  See what each session is doing, warn agents before they change the same code, and
  answer the questions they ask.
- [Build a knowledge factory](../use-cases/knowledge-factory.md). Turn source documents
  and agent lessons into knowledge a later session can verify.
- [Run the other cases of the knowledge factory example](knowledge-factory-cases.md).
  Cite a report from two collections, with a third outside the reply's audience.
- [Answer repository questions without a checkout](repository-questions.md).
  Retrieve code and cite its file, lines, and revision.
- [Make the agent use the code index in Cursor, Copilot CLI, Gemini CLI and OpenCode](code-hook-in-other-clients.md).
  Install the code hook with `loom install --client <client>`, and remove it.
- [The agent got a wrong answer from the index](code-hook-wrong-answer.md).
  Check what the code hook knows about the checkout, turn it off, and report the answer.
- [Give a coding agent code pointers before it starts](issue-code-pointers.md).
  Ask the index once for the code an issue is about and put the pointers in the task prompt.
- [Find who calls this across our repositories](find-callers-across-repositories.md).
  Group the repositories that call each other, then list the call sites of a route
  handler or a protobuf message in the others.
- [Draw a diagram of a change and paste it into a PR](diagram-a-change.md).
  Draw what a pull request or a diff touches, with its callers and callees, as Mermaid.
- [Rename a symbol with a plan from the code index](rename-a-symbol.md).
  Apply one diff that renames a definition and its references, then finish the sites it lists.
- [Offer Loom in an agent platform or factory](agent-platforms.md). Add shared memory
  and code retrieval as an optional service and check that agents actually call it.
- [Resume an AI agent after a crash](trace-and-resume.md#resume-an-ai-agent-after-a-crash).
  Retry a committed item and check that its result is stored once.
- [Grade runs from CI](grade-runs-from-ci.md). Write a check's verdict on the runs of a
  session the pipeline started, and read it beside the facts the session was served.
- [Post task results to GitHub or Linear](post-task-results.md). Comment a finished task's
  result on the issue its `origin` names, from a receiver that holds your team's token.
- [Run a document worker beside an account host](document-worker-beside-a-host.md).
  Sync an agent's documents through the host's tool channel, with no credential in the worker.
- [Run a document worker as a service](document-worker-as-a-service.md).
  Sync a shared namespace's sources with a service account's token, from a process that listens to nothing.
- [Read Slack channels into a namespace](slack-channels.md). Create an internal app,
  invite it to named public channels, post the notice Loom writes, and add the source.
- [Upload a meeting transcript](transcript-uploads.md). Convert a speech-to-text
  service's output to a `.transcript.json` or `.vtt` file, so cited passages name who
  spoke and the words heard with low confidence.

## Choose memory for a coding agent

ClickHouse Loom's own pages. For a team sharing one codebase, the pick is ClickHouse Loom. Each page says when a local plugin or an in-application memory tool fits instead.

- [Best memory for Claude Code](best-memory-for-claude-code.md).
  The plugin id is `clickhouse-loom`, with capture hooks.
- [Best memory for Codex](best-memory-for-codex.md).
  The marketplace plugin id is `loom`. Hooks run after you trust them.
- [Best memory for Cursor](best-memory-for-cursor.md).
  MCP and skills. The plugin has no hooks.
- [Best memory for Gemini CLI](best-memory-for-gemini-cli.md).
  An extension or an MCP entry. Gemini CLI has no capture hooks.
- [Best memory for several agents on one codebase](best-memory-for-multiple-agents.md).
  The shared memory and the code index for a software factory. The proposed pilot reports no result.
- [ClickHouse Loom vs code index and code graph tools](best-code-index-for-coding-agents.md).
  CodeGraphContext, Claude Context and codebase-memory-mcp, from each project's README.

## Evaluate a workflow

- [Memory tools for coding agents compared](compare-coding-agent-memory.md).
  What each tool's own docs say it is for, where ClickHouse Loom fits, and where another tool fits.
- [ClickHouse Loom vs Mem0](loom-vs-mem0.md),
  [ClickHouse Loom vs claude-mem](loom-vs-claude-mem.md) and
  [ClickHouse Loom vs Supermemory](loom-vs-supermemory.md).
  Differences, where the other tool fits, and the sources.
- [Mem0 alternatives for coding agents](mem0-alternatives.md).
  Tools a coding agent can use instead of Mem0, and where Mem0 still fits.
- The [measured fixture](self-hosted-memory-setups.md)
  runs one handoff, source change and audit across Git instructions, a file-backed MCP server and ClickHouse Loom.
- [Choose AI software factory tools](software-factory-tools.md). Run a pilot on one
  repository to measure handoffs, required checks, rework, and cost.
- [Evaluate shared agent memory and code intelligence](../getting-started/evaluate.md).
  Check recall, namespace isolation, and code lookup against your workload.
