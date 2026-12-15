---
title: Make the agent use the code index in Cursor, Copilot CLI, Gemini CLI and OpenCode
description: Install Loom's code hook in Cursor (Grok Build), GitHub Copilot CLI, Gemini CLI or OpenCode with loom install, see what it answers and records, and remove it.
---

# Make the agent use the code index in Cursor, Copilot CLI, Gemini CLI and OpenCode

`loom install --client <client>` installs Loom's code hook in Cursor (Grok Build), GitHub
Copilot CLI, Gemini CLI or OpenCode, with the client's MCP entry. It needs macOS or Linux,
Node 18 or newer on `PATH` (OpenCode runs the hook in its own process and needs none), and
a repository the [code index](../features/code-index/overview.md) holds. Before the agent
reads, searches or runs a shell command, the hook checks the call, and answers a whole-file
read of a large file or a one-file symbol search from the index when the file is unchanged
since the indexed commit. This page covers installing the hook, what it does in each
client, what it records and how to remove it.

The Claude Code and Codex hooks ship with the Loom plugin
([Claude Code](../features/integrations/claude-code.md),
[Codex](../features/integrations/codex.md)); `loom install` does not install them.

## Install the hook

```bash
loom install --client gemini
```

Name one or more of `cursor`, `copilot`, `gemini` and `opencode`. The command:

1. writes the client's MCP entry with an `X-Loom-Client` header naming the client, so the
   server attributes the client's MCP calls to it;
2. copies the code hook bundle the `loom` package ships to `~/.loom/code-hook/<version>/`;
3. writes the server URL and token to `~/.loom/config.json` (mode 0600), where the hook
   reads them;
4. adds the hook to the client's configuration, as the table below lists.

| Client              | Hook configuration                                                                                    | MCP entry                          |
| ------------------- | ----------------------------------------------------------------------------------------------------- | ---------------------------------- |
| Cursor (Grok Build) | entries merged into `~/.cursor/hooks.json`, after a self-test ([below](#cursor-grok-build))           | `~/.cursor/mcp.json`               |
| GitHub Copilot CLI  | `~/.copilot/hooks/loom-code-hook.json`, a file of its own (`$COPILOT_HOME` replaces `~/.copilot`)     | `~/.copilot/mcp-config.json`       |
| Gemini CLI          | entries merged under `hooks` in `~/.gemini/settings.json`                                             | `~/.gemini/settings.json`          |
| OpenCode            | `~/.config/opencode/plugins/loom-code-hook/server.js`, a directory of its own, which loads the bundle | `~/.config/opencode/opencode.json` |

Restart the client afterwards. The entries name the Node binary and the bundle by absolute
path. Running the command again with the same `loom` changes no file and prints one
`code hook unchanged` line. A newer `loom` moves the entries to its own bundle and removes
the bundle versions no client names. A configuration file with comments is left as it is:
the command prints the entries to add by hand and exits 1. `--dry-run` writes nothing and
prints only Loom's own entries, never the rest of a file that holds credentials.

`--no-hook` writes the MCP entry only. Without `--client`, `loom install` writes the MCP
entry of every client it finds, then on a terminal asks for each of these clients that has
no hook yet whether to add it; `--hook` adds it for every one found without asking. A run
that leaves an installed hook as it is, with `--no-hook` or without `--client`, still
writes its server URL and token to `~/.loom/config.json`, so the hook uses the same token
as the new MCP entry. When a client's hook fails, for example with no Node 18 on `PATH`,
its MCP entry is still written, the other clients are still installed, and the run ends
with `installed: …; failed: …` and exit 1.

### Cursor (Grok Build)

Cursor blocks a call when a hook's output does not match its schema. The hook is checked
with Grok Build 3.34.14 and 3.34.23. The output it prints for a call it lets run names no
permission, so the run mode you chose in Cursor still decides whether a command asks. In
recorded sessions, Cursor ran `Shell`, `Grep` and `Read` calls whose `preToolUse` hook
printed that output (3.34.14), and in the Allowlist run mode it still asked before a shell
command that is not on the allowlist (3.34.23). Before it adds the hook's entries to
`~/.cursor/hooks.json`, `loom install --client cursor` runs the installed hook on a shell
call it lets run, and refuses to install it unless the hook exits 0 printing exactly that
output within 5 seconds. Cursor puts your email address in every hook payload
(`user_email`); the hook neither records nor sends it.

The same command asks whether to keep full session transcripts (`--record-sessions`
answers it). Yes installs Cursor's
[transcript capture](../features/integrations/cursor.md#transcript-capture) as a
`sessionEnd` entry, for a token that names one namespace. The capture entry is written
with the hook's, so it needs Node 18 and a passing self-test too: when the hook fails,
the command adds no capture, and with `--record-sessions` it says so when no capture is
installed. A rerun keeps an installed capture without asking; `--no-record-sessions` takes
it out and says so, even when the hook fails, and leaves the other entries in
`~/.cursor/hooks.json` as they are.
With `codex` in the same command, one question covers both clients and shows what the
answer means for each. When the run installs no Cursor code hook (`--no-hook`, or
auto-detect without `--hook` and without a yes to the hook question), `--record-sessions`
and `--no-record-sessions` leave `~/.cursor/hooks.json` alone: when capture is not
installed, the first prints the command that installs it, and when it is, the second says
it stays on and prints the command that takes it out. Each printed command installs the
code hook too.

## What the hook answers and observes

The hook refuses a call it can answer and puts the index's answer in the refusal, which
the client shows the model. The answer starts `Answered from the Loom code index at
<commit> instead of running <tool> on <path>` and ends `To run the original anyway, repeat
the identical call once.` Every other call runs as usual.

| Client              | Where the answer reaches the model                                                                         |
| ------------------- | ---------------------------------------------------------------------------------------------------------- |
| Cursor (Grok Build) | the deny's `agent_message` and `user_message`                                                              |
| GitHub Copilot CLI  | the deny's `permissionDecisionReason`                                                                      |
| Gemini CLI          | the deny's `reason`                                                                                        |
| OpenCode            | the call's tool error; a subagent's calls are judged under the subagent's own session, as the parent's are |

Which tools each client's hook may refuse, which it only observes, and the client
versions it was checked with are in the
[client table](../features/code-index/agent-use.md#clients-with-a-code-hook). Support in
these four clients is experimental. Under OpenCode, the model calls Loom's tools through
Code Mode, so an answer names them as `tools.loom.<tool>`, and a read, search or shell
call a Code Mode program makes is only observed: a refusal would reach the program, not
the model.

## What is recorded

Code lookups, and the paths and line ranges of the local reads and searches the hook
checks, are recorded per session; never file content. The maintainers of the repository
(admins of its namespace) see every session, and other readers see their own
([agent use](../features/code-index/agent-use.md#what-a-code-hook-records)).

| Switch                                          | Effect                                                      |
| ----------------------------------------------- | ----------------------------------------------------------- |
| `git config loom.codeShunt off` in a repository | the hook answers nothing there                              |
| `LOOM_CODE_SHUNT=off`                           | the hook answers nothing anywhere; reads are still recorded |
| `LOOM_SHUNT_REPORT=off`                         | the hook records nothing                                    |

Set the environment variables where the client starts, since the hook inherits the
client's environment.

## Check it

`loom doctor --client`, run in a checkout, examines this machine as a coding-agent client.
For each client it prints a `client:code-hook:<client>` line: the hook configuration, the
bundle and the Node that runs it, a FAIL when either is gone or the Node is older than 18,
and a WARN when the bundle is older than this `loom` or the client has Loom's MCP entry and
no hook. Every client's line passes with no hook on Windows, where `loom install` adds
none. Lines named `client:code-hook:checkout`, `base`, `local-files`,
`principal` and `reporting` follow: the index the hook matched for the
checkout, whether it can tell which files are unchanged since the indexed commit, who it
records as, and the events waiting to be posted. [The agent got a wrong answer from the index](code-hook-wrong-answer.md) says
what each line means and what to do about it.

## Remove the hook

```bash
loom install --remove --client gemini
```

The command removes Loom's hook entries (those that name `~/.loom/code-hook/`), Copilot
CLI's hook file, OpenCode's plugin directory, the MCP entry named `--name` (`loom` by
default) when it carries the `X-Loom-Client` header install writes, Cursor's capture
wrapper, and the bundle versions no client names. It prints one line per thing removed,
or `nothing to remove`. It leaves `~/.loom/config.json` and `~/.loom/token`, which other
clients read, and an MCP entry without the header, which it names for you to delete by
hand.

`--remove` takes only these four clients. The Claude Code hook goes with
`claude plugin uninstall clickhouse-loom@loom`, and the Codex hook with
`codex plugin remove loom@loom`.

## Related

- [Connect to Loom's MCP server](../features/integrations/mcp-clients.md#wire-a-client-with-loom-install):
  every `loom install` flag.
- [Agent use and session timelines](../features/code-index/agent-use.md): the events the
  hook records and the adoption report.
- [Code index](../features/code-index/overview.md).
