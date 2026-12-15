---
title: The agent got a wrong answer from the index
description: When Loom's code hook answers a read or search with lines that do not match the checkout, run the call locally, check what the hook knows about the checkout, turn the hook off and report the answer.
---

# The agent got a wrong answer from the index

Loom's code hook answers a whole-file read of a large file, or a one-file symbol search,
from the [code index](../features/code-index/overview.md) only when the file in the
checkout is unchanged since the indexed commit. An answer whose lines differ from the file
in the checkout is a wrong answer. This page shows how to run the agent's call anyway,
check what the hook knows about the checkout, turn the hook off for one repository or
everywhere, and report the answer.

## Run the call anyway

Every answer starts `Answered from the Loom code index at <commit> instead of running
<tool> on <path>` and ends `To run the original anyway, repeat the identical call once.`
The identical call within ten minutes runs locally (`repeat_allowed`). Keep the answer's
text: its commit, tool and path go in the report.

## Check what the hook knows about the checkout

Run the client check in the checkout where the agent works:

```bash
loom doctor --client
```

In Claude Code and Codex, the `loom-status` skill (`/clickhouse-loom:loom-status`,
`$loom-status`) prints the same checkout lines as `code hook: <name>` with no Python CLI.
`loom doctor --client` names them `client:code-hook:<name>` and adds one line for each
client in which `loom install` put the hook (`client:code-hook:<client>`). It runs the
check with one copy of the hook: the first installed hook whose line does not fail, else
the Claude Code plugin, else the Codex plugin. The checkout lines are that copy's view,
read with its own settings and saved state, and the `checkout` line ends with its folder
(`checked with <folder>`).

| Line          | Says                                                                                                                                                                                    | WARN or FAIL when                                                                                                                                                                                                                                                                                                          |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `<client>`    | the client's hook configuration, the bundle it runs and the Node that runs it                                                                                                           | FAIL: the Node binary or the bundle is gone, or the Node is older than 18. WARN: the bundle is older than this `loom`, or the client has the MCP entry `loom install` writes and no hook. The fix: `loom install --client <client>`. On Windows every client's line passes with no hook: the hook supports macOS and Linux |
| `checkout`    | the checkout's root, and the repository, branch and namespace of the index the hook matched, the remote it matched through and the indexed commit; in memory mode, that the hook is off | WARN: no token, the lookup got no answer, or the repository is indexed in a namespace the token cannot read. `loom doctor --client` also warns when it cannot run the check: no Node 18+, no hook or plugin, or a plugin older than the check, which the line names with its update                                        |
| `base`        | how the hook tells which files are unchanged: `local`, `server`, `unknown` or `capped`                                                                                                  | WARN: `unknown` or `capped`, where every read and search runs locally                                                                                                                                                                                                                                                      |
| `local-files` | how many files differ from the indexed commit and run locally, and the first five; only the committed ones when `git status` did not answer in time                                     | never                                                                                                                                                                                                                                                                                                                      |
| `principal`   | who the hook asks and records as, and where its token came from                                                                                                                         | WARN: the token names no subject                                                                                                                                                                                                                                                                                           |
| `reporting`   | whether the hook records its decisions, how many events wait to be posted, and how many wait for another server or token to post them                                                   | WARN: events wait for a server too old to take them, or for more than an hour                                                                                                                                                                                                                                              |

In `local` mode the checkout holds the indexed commit, and the hook diffs it with `git`.
In `server` mode the checkout lacks it: the hook takes a base commit both sides hold, the
server lists the files changed from the base to the indexed commit, and `base` names the
base and the ref it came from. Either way a file counted in `local-files`, committed or
edited since the indexed commit or untracked, runs locally
([how the hook decides](../features/integrations/claude-code.md#only-files-unchanged-since-the-indexed-commit)).

A wrong answer about a file that differs from the indexed commit while `base` reads
`local` or `server` is a defect: report it. For a short while after the index moves to a
newer commit, an answer can still carry that commit's lines, since the hook reads the
indexed commit the server last saw, up to 30 seconds old.

## `index_base_unknown`: push or pull

`base` reads `unknown` when the checkout and the server's mirror hold no commit in common
that the hook can use, the server cannot tell, or the server is older than the hook. The
hook then answers nothing in the checkout and records each call as `index_base_unknown`.
`capped` means more than 20,000 files are in the checkout's own diff, or more than 5,000
in the server's list (`base_diff_capped`). Neither gives a wrong answer: every read and
search runs locally, and the index goes unused.

The line names the cause and its fix. Most often it is push or pull: push the branch so
the server's mirror holds its commits, or pull so the checkout holds a commit the mirror
has. Then run the check again. The repository's **Agent use** tab lists both reasons
under "Can be fixed" ([agent use](../features/code-index/agent-use.md#the-agent-use-tab)).

## Turn the hook off

| Scope            | Switch                                                          |
| ---------------- | --------------------------------------------------------------- |
| one repository   | `git config loom.codeShunt off` in the checkout                 |
| every repository | `LOOM_CODE_SHUNT=off` in the environment the client starts with |

With either switch every read and search runs and the index is not asked; the hook
records each call as `shunt_off` unless `LOOM_SHUNT_REPORT=off`. In an indexed checkout
the `base` line then passes and names the switch; elsewhere the `checkout` line does. `git config --unset loom.codeShunt` turns
the hook back on in the repository.

## Report it

The bug form is a public GitHub issue. Add only the lines and paths you may share, or
reproduce the wrong answer on a file you can publish, and leave out private code, paths
and query text.

1. Run `loom report --open`. It opens the bug form with the versions filled in and prints
   the Environment field.
2. Add the output of `loom doctor --client` (or the `loom-status` lines) run in the
   checkout, the answer's text, the file's lines in the checkout, and the output of
   `git rev-parse HEAD` and `git status --short -- <path>`.
3. Add the step from the session's timeline, which holds what the hook decided and the
   answer the agent followed. Open it from the **Sessions** list on the repository's
   **Agent use** tab, or ask for it:

   ```bash
   loom call code.session_timeline session_id=<session>
   ```

   ([one session's timeline](../features/code-index/agent-use.md#one-sessions-timeline))

## Related

- [Make the agent use the code index in Cursor, Copilot CLI, Gemini CLI and OpenCode](code-hook-in-other-clients.md):
  install and remove the hook.
- [Agent use and session timelines](../features/code-index/agent-use.md): what the hook
  records.
- [Claude Code: the code hook](../features/integrations/claude-code.md#only-files-unchanged-since-the-indexed-commit).
