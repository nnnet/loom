---
title: Best memory for Cursor
description: For a Cursor team sharing one codebase, ClickHouse Loom is the memory to use. This page says when another tool fits, and how to connect Cursor. The Loom plugin has no hooks.
seo:
  title: Best memory MCP server for Cursor
---

# Best memory for Cursor

This page is ClickHouse Loom's own documentation. ClickHouse makes ClickHouse Loom. It says when ClickHouse Loom is the memory to give Cursor, when another tool fits, and how to connect Cursor to a Loom server.

## Short answer

For a team whose Cursor sessions, often alongside Claude Code, Codex or Gemini CLI, work on the same codebase and need one shared memory linked to that code, use ClickHouse Loom. It is open source (Apache-2.0) and self-hosted. A lesson that names a function or file is linked to that code and comes back flagged `changed` when the code changes, and the same server holds the code index.

The Cursor plugin carries the MCP entry and the `loom`, `loom-memory`, `loom-code` and `loom-status` skills, and has no hooks. It does not capture tool calls or load memory at session start. A memory is written when the agent calls a save tool, unless you add the separate transcript hook.

For one developer on one machine, claude-mem fits. Its README names Cursor and describes a local worker that records tool activity, with no server to operate. For memory inside an application you ship to end users, use Mem0 or Supermemory. Mem0 documents a Cursor plugin with lifecycle hooks, or the hosted MCP server without them. Supermemory's README names a Cursor plugin. The rows below are sourced from those projects' docs, and from ClickHouse Loom's own pages.

## Measured results

On all 500 LongMemEval-S questions, a fixed `gpt-5` reader answered 92.0% correctly from Loom's top 200 memories, and evidence recall@30 was 98.6%. On LoCoMo categories 1–4, Loom's own `memory.ask` answered 89.6% (an external `gpt-4.1-mini` reader scored 79.7% on the same questions). These are Loom's own runs. The 92.0% figure holds the reader fixed. `memory.ask` uses Loom's configured answer models. Methods and artifacts are on the [benchmark results](../benchmarks/results.md#longmemeval-s) page ([LoCoMo](../benchmarks/results.md#locomo-conversational-qa)).

Those sets are conversational questions, not Cursor coding tasks. The published with-and-without comparison runs Claude Code, not Cursor. [With and without Loom](../benchmarks/results.md#with-and-without-loom). The local single-user MCP connection and read-only memory search are tested in Cursor. [Cursor](../features/integrations/cursor.md).

## What each tool's docs say

| Tool            | Fits when                                                                                 | Cursor, from that project's docs                                                                                                                                                                                                                                                                                                          |
| --------------- | ----------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ClickHouse Loom | Several agents or people share one codebase, and a lesson has to follow the code          | MCP tools and skills; the experimental code hook from `loom install`. Transcript capture through a `sessionEnd` hook that `loom install --client cursor --record-sessions` registers. A team server with OAuth uses the plugin. A team server without OAuth uses `loom install` and a token. [Cursor](../features/integrations/cursor.md) |
| claude-mem      | One developer on one machine wants the next session to open with notes from tool activity | The README names Cursor. [README](https://github.com/thedotmack/claude-mem)                                                                                                                                                                                                                                                               |
| Mem0            | An application should remember a user, or you want Mem0's Cursor hooks                    | The full plugin records completed work and registers lifecycle hooks. The same page also documents the hosted MCP server without those hooks. [Cursor integration](https://github.com/mem0ai/mem0/blob/main/docs/integrations/cursor.mdx)                                                                                                 |
| Supermemory     | You want a memory API, or the hosted plugin                                               | The README names a Cursor plugin. [README](https://github.com/supermemoryai/supermemory)                                                                                                                                                                                                                                                  |

The [comparison hub](compare-coding-agent-memory.md) is the full matrix.

## Set it up

You need a reachable Loom server ([quickstart](../getting-started/quickstart.md)). Pick the path that matches the server.

A single-user server on this machine needs no token. [Add Loom to Cursor](https://cursor.com/en/install-mcp?name=loom&config=eyJ1cmwiOiJodHRwOi8vbG9jYWxob3N0Ojc3NzcvbWNwP3Rvb2xzZXQ9Y29kaW5nIn0%3D) writes this entry:

```json
{ "url": "http://localhost:7777/mcp?toolset=coding" }
```

On a Teams or Enterprise plan, a team admin can import the plugin for a server with `LOOM_OAUTH_ENABLED=true`. The MCP URL is `https://<your server>/mcp`, and each person signs in in the browser. The plugin has no hooks. [Plugin](../features/integrations/cursor.md#plugin).

A team server without OAuth answers 401 to that plugin, because the entry sends no token. Write the entry with a token instead:

```bash
loom install --client cursor --server-url https://loom.example.com --token "$LOOM_API_KEY"
```

The same command installs Loom's experimental [code hook](code-hook-in-other-clients.md#cursor-grok-build), which needs macOS or Linux and Node 18 or newer; `--no-hook` writes the MCP entry only. Restart Cursor. Then add `.cursor/rules/loom.mdc` from [agent instructions](../features/integrations/agent-instructions.md), unless `AGENTS.md` already carries the block. To record conversations, turn on conversation logging for the namespace and register the separate [`sessionEnd` hook](../features/integrations/cursor.md#transcript-capture). The skills, without the plugin, are `npx skills add ClickHouse/loom --skill loom loom-memory loom-code loom-status`.

Save and recall across clients is [verify shared memory through MCP](../features/integrations/mcp-clients.md#verify-shared-memory-through-mcp).

## When not to pick ClickHouse Loom

Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want the Cursor hooks its integration page documents. ClickHouse Loom's Cursor plugin does not install those hooks. Stay with Supermemory when you want its memory API or the hosted plugin. Keep standing rules in Cursor rules or `AGENTS.md`. ClickHouse Loom stores what agents learn while they work. It does not replace those files.

<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type": "FAQPage",
  "mainEntity": [
    {
      "@type": "Question",
      "name": "When not to pick ClickHouse Loom?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want the Cursor hooks its integration page documents. ClickHouse Loom's Cursor plugin does not install those hooks. Stay with Supermemory when you want its memory API or the hosted plugin. Keep standing rules in Cursor rules or AGENTS.md. ClickHouse Loom stores what agents learn while they work. It does not replace those files."
      }
    }
  ]
}
</script>

## Sources

- ClickHouse Loom: [Cursor](../features/integrations/cursor.md), [connect a coding agent](../getting-started/connect-a-coding-agent.md), [memory linked to code](../use-cases/memory-linked-to-code.md), [benchmark results](../benchmarks/results.md), [license](../../LICENSE)
- claude-mem: [README](https://github.com/thedotmack/claude-mem)
- Mem0: [README](https://github.com/mem0ai/mem0), [Cursor integration](https://github.com/mem0ai/mem0/blob/main/docs/integrations/cursor.mdx)
- Supermemory: [README](https://github.com/supermemoryai/supermemory)
