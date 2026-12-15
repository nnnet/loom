# Loom hooks for Cline

Two Cline hooks give a Cline agent Loom's memory without a tool call, and record each task as a Loom run. The agent gets the session primer and the memories recalled for its task on its first tool call, and a file's memories when it reads that file (and after it edits one). The task's run shows on the Runs page and in `run.active`, with the files it edits and a warning before an edit when another active run is changing the same file ([the task's run](#the-tasks-run)). They run the Claude Code plugin's hook scripts unchanged (`../claude-code-plugin/hooks/`), through `loom-cline.mjs`, which translates Cline's payload to theirs. Loom's tools in Cline come separately, through MCP: for the CLI, `cline mcp add` ([MCP clients](../../docs/features/integrations/mcp-clients.md#other-editors-and-agents)).

Experimental: tested with the Cline CLI 3.0.74 on Linux (`cline --json -y`), with project hooks in `.clinerules/hooks/`. On that version the hooks did not run from the directory the CLI's `--hooks-dir` option names, so install them in the project.

## What Cline shows the model

On Cline CLI 3.0.74, a hook's `contextModification` reaches the model's next request only when PreToolUse returns it. What TaskStart and UserPromptSubmit return does not reach the model: asked to quote every hook note in its context, a model saw only PreToolUse's. So the hooks work like this:

| Cline hook                                                                                                                              | What it does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| --------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `UserPromptSubmit`                                                                                                                      | Applies a `loom:` switch and keeps its answer for the next tool call ([off the record](#off-the-record)), begins the task's run at its first prompt and reports each prompt (`loom-run.mjs`), and keeps the task's first prompt. Cline's own `[SYSTEM]` continuation prompts are skipped.                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `PreToolUse`, the task's first tool call                                                                                                | Adds the session primer (`loom-session-start.mjs`) and the memories recalled for that prompt (`loom-prompt-recall.mjs`). The primer's conversation-recording line is left out, because it speaks of the plugin's Stop hook, which Cline does not run.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `PreToolUse`, the first tool call after a person's prompt                                                                               | Adds the prompt's `loom:` switch answer ahead of the rest, or, for a prompt that must not run, cancels the call ([off the record](#off-the-record)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `PreToolUse` on a Loom MCP tool while the task is off the record                                                                        | Cancels the call with the line of the plugin's tool hold (`loom-tool-hold.mjs`) ([off the record](#off-the-record)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `PreToolUse` on a file read (`read_files`, its first three files) or edit (`editor`, `write_to_file`, `replace_in_file`, `apply_patch`) | Adds the memories about that file, or about each file an `apply_patch` names, up to three (`loom-file-context.mjs`, `memory.for_file`), once per file per task within 30 minutes (`LOOM_FILE_CONTEXT_TTL_MIN`). Since the model sees them on its next request, the read that comes before an edit is what brings them in time. On a read the block's heading still speaks of an edit: it is the plugin's pre-edit block. The block holds no document sections and no edit lines: the server's table of the files each coding agent loads by itself has no row for Cline, so the plugin's script asks for no documents under Cline, and the server never offers a section of a `.clinerules/` file Cline already loads. |

Every hook exits 0 and answers `{"cancel": false}`, with `contextModification` when there is something to add, except at a call it cancels: `{"cancel": true, "errorMessage": "<line>"}`. Cline ends the agent's turn at a cancelled call, with that line as the reason. If the Loom directory is missing or Node 18+ is not found, a hook adds nothing. If the server is unreachable, it adds only the primer's static notes. The task goes on in each case.

Keep the [agent instructions](../../docs/features/integrations/agent-instructions.md) block in `.clinerules/` beside the hooks: it covers what the hooks do not, such as saving stated facts and searching memory mid-task, and replace its paragraph that starts "Every task:" with "Every task: make these two calls." as that page says, so both calls stay required.

## The task's run

Each Cline task is one Loom run, `cc-<task id>` with client `cline` ([client coverage](../../docs/features/runs.md#client-coverage)):

- The task's first prompt begins it (`run.begin`), with that prompt as its goal and the checkout's repository, branch, `HEAD` and merge base with `origin/HEAD`, and every prompt reports it (`run.progress`). The hook waits for these requests, each bounded at 1.5 seconds.
- Before the first edit of a file in the run, the edit's hook sends `run.intent` with the file's checkout-relative path and waits at most 800 ms for the answer. It sends it only while the server's health answer, as the task's primer last read it, says `run_intent_hook: true`, and stops for the task after two timeouts with no answer between them. A timeout or an error adds nothing and never stops the edit. When another active run is changing the same file, the agent gets one line saying so, ahead of the file's memories; like them, Cline shows it on the model's next request, after the edit (above).
- Cline has no hook event for an edit's result, a turn's end or a task's end. A file whose call before its edit was not made or not answered stays unrecorded. The run reads `working` while it is active, never `turn_ended` or `idle`, and reads `stuck` only after repeated failed checks, which these hooks do not report. The server closes the run once no request has named it for 4 hours (`LOOM_RUN_IDLE_CLOSE_SECONDS`).
- The run shows its presence outside its namespace ([who sees a run](../../docs/features/runs.md#who-sees-a-run)) only after a task's primer told the person who sees it, once per server, namespace and repository. The task whose primer first tells it began its run before, so that run shows none. With `LOOM_RUN_PRESENCE=off` no run shows it.

## Off the record

A prompt that starts with `loom: off-record` keeps the rest of the task out of Loom, as in the Claude Code plugin: the run gets only its mark, with no goal, checkout or files, and no recall or file block is asked. `loom: on-record` resumes, and `loom: no-recall` skips the recall and file blocks of one prompt. Cline shows the model nothing the prompt hook answers, so the switch reaches the agent through the next tool call:

- That call's context starts with the switch's answer: the agent's line, then the person's line with the instruction to reply with it. The agent reads it only after that call, so an agent that replies with no tool call never sees it.
- While the task is off, every prompt's next tool call tells the agent not to call the Loom tools, and a call of one is cancelled with the line of the plugin's tool hold, since the agent's own save or search would carry the task's text to Loom. A Loom tool is an MCP tool, `<server>__<tool>` in Cline, of a server with `loom` as one of its words, such as the `loom` of `cline mcp add loom`.
- A prompt that is only a switch, or whose `off-record` could be kept nowhere, does not run: Claude Code blocks such a prompt, and here its next tool call is cancelled with the person's line.

## Install

1. Get a Loom checkout, or a release's source archive, and note the absolute path of its `integrations/cline` directory.
2. Copy the two hooks into the project's `.clinerules/hooks/` and keep them executable. A project whose rules are one `.clinerules` file turns it into a directory first, moving the rules into a file inside it:

   ```bash
   mkdir -p .clinerules/hooks
   cp /path/to/loom/integrations/cline/hooks/* .clinerules/hooks/
   ```

3. Give the hooks their environment, in the shell that starts `cline`:

   ```bash
   export LOOM_CLINE_DIR=/path/to/loom/integrations/cline
   export LOOM_BASE_URL=https://loom.example.com
   ```

   Keep a token for the namespace in `~/.loom/token` (`loom init` and `loom mint-token --save` write it there) or `~/.loom/config.json`, or set `LOOM_API_KEY`. With no token, the hooks send nothing and do not sign the machine up. The namespace is `LOOM_NAMESPACE`, else the `namespace` that `loom init` saved in `~/.loom/config.json`, else the token's own (`coding` for a token whose only namespace is `*`). Of the plugin's settings, these apply here: `LOOM_INJECT_CONTEXT=false` turns off the primer, `LOOM_PROMPT_RECALL=off` or `LOOM_PROMPT_CONTEXT=off` the recall (only the task's first prompt is ever recalled), and `LOOM_FILE_CONTEXT=false` the file block, with `LOOM_FILE_CONTEXT_TTL_MIN` and `LOOM_FILE_CONTEXT_TOKENS` as in the plugin; `LOOM_RUN_LEDGER=off` records no run, and `LOOM_RUN_PRESENCE=off` keeps a run's presence in its namespace; `LOOM_AUTO_SIGNUP` defaults to off ([plugin README](../claude-code-plugin/README.md)).

## Check it

From the Loom checkout:

```bash
node --test integrations/cline/tests/*.test.mjs
```

Most tests fake the plugin's scripts; the ones that need them run the real scripts with no server, with one that must receive nothing, or with a fake one that records what the task's run sends. To see the hooks in a real task, run `cline --json -y "<task>"` in the project after writing a memory whose `files` names a file the task reads, and ask the agent which Loom notes it saw.
