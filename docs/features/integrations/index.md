# Integrations

Integrations put Loom's tools in front of a model, capture its conversations, or receive
its telemetry. Each one below is opt-in; one you leave unconfigured does nothing (Loom on
a bare ClickHouse service is a complete deployment). They fall into three groups:

- **Agent-side:** put Loom's tools in front of a model (plugins, MCP clients, framework
  adapters).
- **Capture:** feed the conversation and observation planes without the agent's help
  (plugin hooks, transcript templates).
- **Backend:** receive Loom's telemetry, or delete a user's data in another system during
  erasure (Langfuse and ClickStack).

## Map

| Integration                                                                                                                                                                                          | Kind                                                                                                        | Where                                                                                                                |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Claude Code                                                                                                                                                                                          | plugin: MCP tools, hooks, code shunt, skills                                                                | `integrations/claude-code-plugin/`: [claude-code.md](claude-code.md)                                                 |
| Codex                                                                                                                                                                                                | plugin: MCP tools, hooks, code shunt, skills                                                                | `integrations/codex-plugin/`: [codex.md](codex.md)                                                                   |
| Hermes (experimental)                                                                                                                                                                                | native memory provider: model-selected recall and fact writes; live server qualification pending            | [source setup](../../../integrations/hermes-memory/README.md)                                                        |
| Claude Agent SDK and `claude -p`                                                                                                                                                                     | the plugin loaded by path (MCP tools, hooks, skills), or the MCP entry by flag                              | [headless bots](../../guides/headless-bots.md#3-connect-the-runtime)                                                 |
| Kiro (IDE and CLI)                                                                                                                                                                                   | MCP client config, a steering file, the `loom` and `loom-code` skills; no hooks                             | `loom install --client kiro`: [headless bots](../../guides/headless-bots.md#kiro-cli)                                |
| Claude Desktop, Cursor, Cline, Windsurf, Zed, Gemini CLI, OpenCode, GitHub Copilot CLI                                                                                                               | MCP client config; the code hook for Cursor, GitHub Copilot CLI, Gemini CLI and OpenCode (experimental)     | `loom install --client …`: [mcp-clients.md](mcp-clients.md), [code hook](../../guides/code-hook-in-other-clients.md) |
| GitHub Copilot in VS Code                                                                                                                                                                            | MCP tools                                                                                                   | [Copilot and editor profile setup](vscode.md)                                                                        |
| Any MCP client without a plugin                                                                                                                                                                      | an instruction block for the client's rule file                                                             | [agent-instructions.md](agent-instructions.md)                                                                       |
| Gemini CLI                                                                                                                                                                                           | extension: MCP tools and the `skills/` folder (`loom`, `loom-memory`, `loom-code`, `loom-status`); no hooks | `gemini extensions install`: [gemini-cli.md](gemini-cli.md)                                                          |
| GitHub Copilot CLI (experimental)                                                                                                                                                                    | plugin: MCP tools and the `loom`, `loom-code` skills                                                        | `copilot plugin install`: [mcp-clients.md](mcp-clients.md#other-editors-and-agents)                                  |
| JetBrains, Visual Studio, Neovim, Emacs and other agents                                                                                                                                             | MCP client config                                                                                           | [other editors and agents](mcp-clients.md#other-editors-and-agents)                                                  |
| claude.ai, ChatGPT, Copilot Studio, Replit Agent, Lovable, v0, n8n, Dify, Zapier, Make and other hosted services                                                                                     | a custom connector to a Loom the service can reach                                                          | [hosted builders and chat apps](mcp-clients.md#hosted-builders-and-chat-apps)                                        |
| Cline CLI (experimental)                                                                                                                                                                             | hooks: session primer, prompt recall, a file's memories on a read, the task's run with its edited files     | `integrations/cline/`: [README](../../../integrations/cline/README.md)                                               |
| Cursor                                                                                                                                                                                               | MCP tools, skills (untested plugin) + `sessionEnd` capture hook                                             | `.cursor-plugin/`, `integrations/cursor/`: [cursor.md](cursor.md)                                                    |
| Any Agent-Skills client, or a chat client that takes uploaded skills                                                                                                                                 | the `loom`, `loom-memory`, `loom-code` and `loom-status` skills, no hooks                                   | `skills/`: [standalone-skills.md](standalone-skills.md)                                                              |
| Aider, Continue (no longer actively maintained), OpenCode, JetBrains AI                                                                                                                              | transcript capture template                                                                                 | `integrations/generic/`: [below](#transcript-capture-hooks)                                                          |
| Agents that only use shell grep                                                                                                                                                                      | the grep shim                                                                                               | `integrations/grep-shim/`: [grep-shim.md](grep-shim.md)                                                              |
| LangChain, LlamaIndex, OpenAI Agents SDK, CrewAI, AutoGen, AG2, Microsoft Agent Framework, Google ADK, Claude API memory tool, Pydantic AI, DSPy, Mastra, AI SDK, LangGraph, Strands Agents, Pipecat | SDK retrievers, memory adapters and tools                                                                   | `loom.integrations.*` in Python, `@clickhouse/loom/integrations/*` in TypeScript: [frameworks.md](frameworks.md)     |
| LangGraph.js                                                                                                                                                                                         | TypeScript memory store                                                                                     | `@clickhouse/loom/integrations/langgraph`: [LangGraph.js](frameworks.md#langgraphjs)                                 |
| Agent orchestrators                                                                                                                                                                                  | shared MCP mount                                                                                            | [frameworks.md](frameworks.md)                                                                                       |
| Agent Substrate                                                                                                                                                                                      | MCP through the egress gateway, per-agent token                                                             | [agent-substrate.md](agent-substrate.md)                                                                             |
| AX (sandboxed agent tasks)                                                                                                                                                                           | Workspace manifest: MCP config, `AGENTS.md`, run budget                                                     | `integrations/ax/`: [README](../../../integrations/ax/README.md)                                                     |
| Langfuse                                                                                                                                                                                             | traces, retrieval scores, erasure; needs Langfuse                                                           | [langfuse.md](langfuse.md)                                                                                           |
| ClickStack / HyperDX                                                                                                                                                                                 | OpenTelemetry spans, logs, metrics; erasure                                                                 | [clickstack.md](clickstack.md)                                                                                       |
| Git repositories (OKF bundles)                                                                                                                                                                       | export, import, CI lint gate                                                                                | `integrations/okf-ci/`: [okf.md](okf.md)                                                                             |
| GitHub repositories (instruction files)                                                                                                                                                              | a weekly rules PR; closing it declines its rules; a push syncs merged rules                                 | `integrations/instructions-ci/`: [repo-instructions.md](../memory/repo-instructions.md#from-github-actions)          |
| Shell pipelines                                                                                                                                                                                      | `loom memory-search --json-agent`                                                                           | [below](#command-line-search-for-pipelines)                                                                          |
| Provider prompt caches                                                                                                                                                                               | byte-stable `context.pack` prefix                                                                           | [below](#prompt-caching)                                                                                             |
| GitHub                                                                                                                                                                                               | code index, PR history; needs the code workers enabled                                                      | [code index overview](../code-index/overview.md)                                                                     |

## Coding agents

- Plugins (MCP tools, session hooks, code shunt): [connect a coding agent](../../getting-started/connect-a-coding-agent.md),
  then [claude-code.md](claude-code.md) or [codex.md](codex.md).
- Gemini CLI (MCP tools and the repository's `skills/`, no hooks): [gemini-cli.md](gemini-cli.md).
- Any other MCP client (`loom install --client …`): [mcp-clients.md](mcp-clients.md), plus the
  [agent instructions](agent-instructions.md) block in the client's rule file.
- An agent driven through its SDK or its headless command line (the Claude Agent SDK,
  `claude -p`, `codex exec`, Kiro CLI): [headless bots](../../guides/headless-bots.md#3-connect-the-runtime).
- The Cline CLI's hooks (experimental): the session primer, prompt recall, a file's memories on a read and
  the task's run, through the Claude Code plugin's scripts: [`integrations/cline/`](../../../integrations/cline/README.md).
- Skills alone, no hooks: the `loom-memory`, `loom-code` and `loom-status` skills in a skills folder or as
  an uploaded zip ([skills without the plugin](standalone-skills.md), which also says which of these
  routes fits which client), `npx skills add ClickHouse/loom --skill loom loom-memory loom-code loom-status`,
  or `claude plugin install loom-code-skill@loom`. Install either the `clickhouse-loom` plugin or
  `loom-code-skill`, not both: the plugin already ships those three skills, and its other skills cover
  what `loom` says.

## Transcript capture hooks

These are templates you wire into a client yourself. Turns are stored only when
conversation logging is on.

Two shell templates pass a finished transcript to `loom ingest-transcript`, which posts
each turn to `conversation.append`:

| Client                                                                  | Template                                     | Wiring                                                                                               | `LOOM_AGENT` default |
| ----------------------------------------------------------------------- | -------------------------------------------- | ---------------------------------------------------------------------------------------------------- | -------------------- |
| Cursor                                                                  | `integrations/cursor/cursor-session-hook.sh` | `sessionEnd` hook in `~/.cursor/hooks.json`, reads hook input on stdin ([cursor.md](cursor.md))      | `cursor`             |
| Aider, Continue (no longer actively maintained), OpenCode, JetBrains AI | `integrations/generic/ingest.sh`             | run after the session on the exported transcript ([README](../../../integrations/generic/README.md)) | `generic`            |

Both need `LOOM_NAMESPACE` and a token (`LOOM_API_KEY`, else `~/.loom/token`).
`LOOM_BASE_URL` defaults to `http://localhost:7777`; `LOOM_BIN` to `loom` on `PATH`.
Limits, exit codes and the dry run are in
[`integrations/generic/README.md`](../../../integrations/generic/README.md).

A transcript is a `.json` array of `{role, content}` objects or a `.md` file with
alternating `# user` / `# assistant` sections. By hand:

```bash
loom ingest-transcript --server-url https://loom.example.com --namespace <ns> --file session.md
```

- The thread is named after the file's resolved path (or `--thread-id`).
- Each turn's `msg_id` hashes its role, content and count of identical earlier turns, so
  re-ingesting a grown file appends only new turns.
- `--dry-run` prints the turn count and sizes, never the text.
- **Logging must be on** (`conversation.set_logging`, off for a new namespace).
  `conversation.append` succeeds even when it drops the turn.
- **Stored turns are not mined.** To write memories from a transcript, post its turns to
  `memory.set_from_messages`.

The plugins capture sessions with their own hooks and do not need these templates
([Claude Code hooks](claude-code.md#what-the-hooks-do)). See
[conversations and sessions](../conversations-and-sessions.md).

## Joining a request across systems

Every HTTP response carries an `X-Request-Id`: yours, if you sent one of 1 to 64 letters,
digits, `.`, `_` or `-`; else a generated UUID.
The same id is written to:

| System              | Where                                                     |
| ------------------- | --------------------------------------------------------- |
| Loom's event ledger | `loom.agent_events.request_id`                            |
| Langfuse            | trace metadata `request_id`                               |
| OpenTelemetry       | span attribute `loom.request_id` in `default.otel_traces` |

Send your own `X-Request-Id` to join Loom's records to your application's logs.

## Command-line search for pipelines

`loom memory-search` runs `memory.search` over HTTP:

```bash
loom memory-search --namespace <ns> --query "retry policy for the ingest queue" --json-agent
```

`--json-agent` prints one JSON envelope (`command`, `query`, `namespace`, `results`; each
result has `memory_key`, `content`, `similarity`, `source`, `temporal_anchor`,
`namespace`, and `use_guidance` when the server serves it). An undecided result also has
`stage` and `said_by`: an idea put forward and never decided, not a rule to act on. An
out-of-date result has `event`: the PR or issue that merged or closed, when, and on a
server with sign-in the writer of a row the caller did not write. Without the flag the
output is a readable list, each label at the start of its hit's excerpt.

| Flag            | Default                                                                   |
| --------------- | ------------------------------------------------------------------------- |
| `--search-mode` | `bm25_hybrid`                                                             |
| `--top-k`       | `10`                                                                      |
| `--token`       | `LOOM_API_KEY`, then `~/.loom/config.json`, then `~/.loom/token`          |
| `--org`         | the token's `org` claim, else `dev`                                       |
| `--server-url`  | `LOOM_BASE_URL`, then `~/.loom/config.json`, else `http://localhost:7777` |

All flags: [CLI reference](../../reference/cli.md).

## Prompt caching

Tool results serialise in a fixed field order, so the same content returns the same
bytes. `context.pack` puts query-independent sections first and returns
`stable_sections`, `stable_prefix_chars` and `stable_hash`. The first
`stable_prefix_chars` characters of `rendered` stay byte-identical until working memory,
the profile or the pins change: put the cache breakpoint there, and compare `stable_hash`
to see whether the prefix moved. The Python SDK exposes `pack.stable_prefix` and
`pack.volatile_suffix`.

Loom's own model calls report `gen_ai.usage.cache_read.input_tokens` and
`loom.llm.prompt_cache_hit_ratio` on their spans.

## Related

- [Agent integration guide](../../guides/agent-integration.md): plugin, MCP or SDK.
- [MCP reference](../../reference/mcp.md): endpoint, toolsets, results, errors.
- [Tokens and grants](../../guides/tokens-and-grants.md): the token each integration needs.
- [Operations reference](../../reference/operations.md#conversation): `conversation.*`.
