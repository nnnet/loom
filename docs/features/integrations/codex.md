# Codex plugin

The Codex plugin gives Codex the same Loom integration as Claude Code: MCP tools, hooks
that capture the session and load a primer, and the code shunt. Its scripts, skills and
listing icon (`assets/`) are generated copies of the Claude Code plugin's; only the wiring
in `integrations/codex-plugin/hooks/hooks.json` differs. Hooks and knobs are documented in
[claude-code.md](claude-code.md); the exceptions are in
[What differs from Claude Code](#what-differs-from-claude-code).
What the plugin sends, and where, is in [data handling](claude-code.md#data-handling).

## Install

```bash
codex plugin marketplace add ClickHouse/loom        # or a path to a local clone
codex plugin add loom@loom
```

The plugin runs on macOS, Linux (glibc or musl; WSL 2 included) and Windows, on x86_64 and
arm64. On macOS and Linux its hooks find Node through `bin/loom-node`; the header helper
runs the `node` on `PATH` and falls back to the launcher. On Windows both run through
`cmd.exe` and use the `node` on the `PATH` Codex starts with.

The plugin brings its own MCP entry (`.mcp.json`): the server URL with
`?toolset=coding`, authenticated by the plugin's header helper,
`bin/loom-mcp-headers.mjs`. Do not add `codex mcp add loom` on top: an entry with the
same name replaces the plugin's, and one under another name lists every tool twice.
The entry lists the whole `coding` toolset, `loom_decision_record` included; the
duplicate check (`tracker.duplicate_check`) is on the `tracker` toolset and runs through
`loom_op`.

### Approve the hooks

Codex runs a plugin's hooks only after the user reviews and trusts them. A change to
the plugin's contents can require another review even when the hook commands stay the
same ([Codex hook trust](https://learn.chatgpt.com/docs/hooks#review-and-trust-hooks)).
The message `plugin contents changed; hook approval required` means the installed
plugin needs that review.

1. Run `codex` interactively and open `/hooks` (or choose **Review hooks** at startup).
2. Review the hooks whose source is `Plugin - loom@loom`, then trust each pending Loom
   hook. The event overview also offers `t` to trust all pending hooks; use it after
   reviewing every pending source. Approving one hook leaves the others pending.
3. Check that the reviewed Loom hooks are trusted, with no Loom hooks awaiting review.
   Start Codex again and check `/hooks` to verify that the approvals persist.

Codex records each approval as a `trusted_hash` under `[hooks.state]` in
`~/.codex/config.toml`. Until approved, the MCP tools work but the pending hooks do
not run, including under `codex exec`. Approval permits execution; use
[Checking it works](#checking-it-works) to verify that capture reaches the server.

Until `loom-session-switch` is trusted, a `loom:` switch gets no answer; until
`loom-tool-hold` is trusted, the agent's Loom tools are not held while the session is
[off the record](claude-code.md#off-the-record); and until `loom-session-start` is
trusted, a fork or a `/clear` of an off session starts on the record. The `hooks` row of
the `loom-status` skill names a Loom hook Codex has not run.

### The token

A single-user server on the same machine needs no token. Otherwise the helper and the
hooks read `LOOM_API_KEY`, then `~/.loom/config.json`, then `~/.loom/token`; an agent
(`LOOM_CLIENT_ID` with a workload token) uses `LOOM_API_KEY` when set, otherwise only the
token it exchanges. On a server with `LOOM_SELF_SIGNUP=open`, the first session with no
credential signs the machine up and writes `~/.loom/config.json` itself
(`LOOM_AUTO_SIGNUP=off` disables this). To use a token you already have:

```bash
mkdir -p ~/.loom && cat > ~/.loom/config.json <<'EOF'
{ "url": "https://loom.example.com", "token": "<writer JWT>" }
EOF
chmod 600 ~/.loom/config.json
```

Get the token from the dashboard's **Settings → Tokens** tab (`<server>/settings`) or with
`loom mint-token --subject you --org <org> --namespaces <ns> --roles writer`. The hooks
need `writer`; the tools can read with `viewer`. See
[tokens and grants](../../guides/tokens-and-grants.md).

### The server

Codex plugins have no install options, so the URL is fixed in the plugin's `.mcp.json`
(`http://localhost:7777` as shipped) and in `plugin-defaults.json` for the hooks. A
deployment that publishes its own marketplace sets both and keeps its name `loom`
(`.agents/plugins/marketplace.json`): the skills and the header helper read only that
marketplace's copy.

For another server on one machine, override the entry in `~/.codex/config.toml` (the
override replaces the plugin's entry whole, helper included), and put the same URL in
`~/.loom/config.json` for the hooks:

```toml
[mcp_servers.loom]
url = "https://loom.example.com/mcp?toolset=coding"
http_headers_helper = '''node -e "const f=require('fs'),p=require('path');if(process.versions.node.split('.')[0]<18)process.exit(1);const d=p.join(require('os').homedir(),'.codex','plugins','cache','loom','loom');const k=v=>v.split(/[.-]/).map(x=>x.padStart(9,'0')).join('.');const v=f.readdirSync(d).filter(x=>f.existsSync(p.join(d,x,'bin','loom-node'))).sort((a,b)=>k(a)<k(b)?-1:1).pop();import(require('url').pathToFileURL(p.join(d,v,'bin','loom-mcp-headers.mjs')).href)" || { l="$(ls -d "$HOME"/.codex/plugins/cache/loom/loom/*/bin/loom-node 2>/dev/null | sort -V | tail -1)"; sh "$l" "${l%/*}/loom-mcp-headers.mjs"; }'''

[mcp_servers.loom.tools.loom_code_read]
output_token_limit = 25000

[mcp_servers.loom.tools.loom_code_rename_plan]
output_token_limit = 25000

[mcp_servers.loom.tools.loom_op]
output_token_limit = 25000
```

Without the `tools` tables, Codex cuts a long reply of those tools to its default
output limit. `loom doctor --client` warns (`client:codex:mcp-limits`) when a started
`[mcp_servers.*]` entry for this server lacks one of these tables. Its fix is
`loom install --client codex` (with `--name <entry>` for an entry not named `loom`) or
adding the table by hand.

Codex runs the helper through `sh -c` on macOS and Linux and through `cmd.exe` on
Windows, with a reduced environment (`HOME` or `USERPROFILE`, `PATH`, the locale and a few
others), and does not expand `${PLUGIN_ROOT}`. So the command starts with `node -e`, which
both shells run: it loads the header helper of the newest installed `loom@loom` under the
home directory's `.codex`. Under `sh`, when that step fails (the `node` on that `PATH` is
missing or older than 18, or no installed copy is found), it falls back to the newest
installed launcher (`bin/loom-node`), which also looks in a version manager's default
directory under `HOME` and in the usual install directories; `LOOM_NODE` and variables such
as `NVM_DIR` do not reach it. On Windows the `node` on `PATH` is the one that runs. With a
custom `CODEX_HOME`, spell the path out. A Codex build that rejects `Authorization` from a
header helper ("returned a reserved header") also needs
`bearer_token_env_var = "LOOM_API_KEY"`, with `LOOM_API_KEY` exported.

`loom install --client codex --server-url https://loom.example.com --token <JWT>` writes
such an override with `bearer_token_env_var` and `?toolset=coding`, adds the
`output_token_limit` of the tools whose replies run long, and writes `url` and `token` to
`~/.loom/config.json` for the hooks ([mcp-clients.md](mcp-clients.md#codex-without-the-plugin)).
On a terminal it also asks "Keep full session transcripts? [y/N]" and writes the answer as
`record_sessions`, unless the file already holds one, which a later run keeps without
asking; `--record-sessions` or `--no-record-sessions` answers it in a script, and with
neither and no terminal nothing is written, so it stays off. With `record_sessions`
on, the hooks turn recording on once in a namespace that is yours alone
([`record_sessions`](claude-code.md#needs-attention-at-session-start)); `LOOM_RECORD_SESSIONS`
outranks the file. `user_corrections: false` in the file, or `LOOM_USER_CORRECTIONS=off`,
stops counting [user corrections](../memory/user-corrections.md) on this machine.
`LOOM_RUN_PRESENCE=off` shares no [presence](../runs.md#who-sees-a-run) of the runs you
start from then on. On, a session start tells you once per repository, as the
needs-attention section's `Tell the user once: …` line, who sees your active runs on it
("Maintainers of _owner/name_ see your active Loom runs on it: …"), ending "Turn this off
with LOOM_RUN_PRESENCE=off. This applies to runs you start from now on."; until then a
run shares none.

### Where things live

| What        | Where                                                                                                                                                         |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| MCP entry   | the plugin's `.mcp.json`; a `[mcp_servers.loom]` in `~/.codex/config.toml` overrides it whole                                                                 |
| Bearer      | `LOOM_API_KEY` → `~/.loom/config.json` `token` → `~/.loom/token`                                                                                              |
| Hook config | `~/.loom/config.json` `{url, token, namespace?, org?, record_sessions?, user_corrections?}`; `LOOM_BASE_URL` overrides; with no `url`, `plugin-defaults.json` |
| Plugin      | `~/.codex/plugins/cache/loom/loom/<version>/`                                                                                                                 |

## What differs from Claude Code

| Codex                                                            | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| no `Read` / `Grep` tools; files are read through the shell tool  | the code shunt watches the shell tool (`Bash`, `shell`, `exec_command`, `local_shell`) for `cat`, `rg`, `grep -r`; the command may be a string or an argv array, and its paths are read from the call's `workdir` when it names one; it answers only for files unchanged since the indexed commit, with the [same refusal](claude-code.md#the-refusal)                                                                                                                                                                                                                                                                     |
| MCP tool calls carry no session id                               | the code shunt also runs before `loom_code_symbol` and `loom_code_callers`, and records a call of the tool a refusal named as following that answer (`observed`, `tool_follow`); it never refuses one; its events name the client `codex`; before `loom_code_rename_plan` it adds the checkout's changed files to `changed_paths` ([rename plans](claude-code.md#a-rename-plans-changed-files))                                                                                                                                                                                                                            |
| edits go through `apply_patch`                                   | file context reads every target path out of the patch text (`*** Update File:` / `*** Add File:`), up to three, and blast radius reads the first; file context looks up each of those files, and its edit lines rank the symbols of all of them together, at most three lines, each file with its own line naming the sections left out                                                                                                                                                                                                                                                                                    |
| `transcript_path` may be missing or in Codex's own shape         | the hooks keep a turn journal: `loom-run` records each prompt, `loom-conversation` each reply (`last_assistant_message`) at Stop; the working-memory note, the run close, the conversation plane and session memory read it                                                                                                                                                                                                                                                                                                                                                                                                |
| no per-turn token counters in the payload                        | `loom-usage` is not wired                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `loom-record`, which reads a shell command's text, is not wired  | no [command conventions](claude-code.md#command-conventions) and no [command cost](claude-code.md#command-cost): no run or call is noted, no row is read and no line is printed                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| no file for the session's shell environment                      | no [test report](claude-code.md#the-test-report): no option is added to `PYTEST_ADDOPTS`, and `loom-test-report`, `loom-prompt-rows` and `loom-test-limit` are not wired; no `LOOM_RUN_ID` in the session's shell, so a commit carries no [Loom-Run trailer](../runs.md#the-loom-run-trailer) unless the shell sets it, and the commits the plugin reports resolve to the run by the other rules                                                                                                                                                                                                                           |
| `SessionEnd` hooks get about one second                          | only fire-and-forget scripts run there (capture, run close, session memory, session brief); conversation turns are sent at Stop, and the working-memory note is written at Stop and before a compaction only: at SessionEnd it is written for a session that ended inside a turn, read from a transcript in Claude Code's row shape, which a Codex transcript is not                                                                                                                                                                                                                                                       |
| no `PostToolUseFailure` event                                    | a `PostToolUse` result flagged as an error (`is_error`, `isError` or `error`) is observed as type `error`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| no launcher                                                      | `loom-run` reports the run's live state (`run.progress`) from its own hook: the turn open at each prompt, the turn ended at Stop and at `Interrupt` (Codex 0.150 or later), and a permission prompt at `PermissionRequest`. The `PermissionRequest` and `Interrupt` reports wait at most 700 ms and print nothing. The prompt and Stop reports wait at most 1.5 s, after two `git` calls of at most 200 ms each that read the checkout at the run's begin and at Stop. `loom-capture` reports after a tool call when a report is due, from the one lookup of the checkout's root and remote that its observation also uses |
| a shell call's result carries no exit status                     | a check is reported only from a runner's summary line (pytest, unittest, vitest, ruff, mypy); a command known only by its exit status (`go test`, `cargo test`, `make lint`, a `LOOM_CHECK_COMMANDS` prefix) is not reported; `HEAD` is read back after every `git commit`, whether or not it made a commit, and sent only when it was made since the run began                                                                                                                                                                                                                                                            |
| no `AskUserQuestion` tool, no notification event                 | no wait on a question asked in the session and no idle prompt is reported, and no answer is recorded as a decision, so no session start tells of that capture; an older Codex ignores the events it does not know                                                                                                                                                                                                                                                                                                                                                                                                          |
| the MCP entry is fixed and names no session                      | SessionStart's primer tells the agent its run's id (`cx-<session_id>`) to pass to `run.complete`, `run.progress` and `run.intent`, and to pass to `question.ask` only in a headless run, asking a person who attends the conversation there; where `CI` or agent mode says no person attends, it says to ask with `question.ask`; Claude Code's entry sends the id in `X-Loom-Run-Id`                                                                                                                                                                                                                                      |
| the mentor-hint hook matches every tool                          | it ignores results without a Loom `hint` and makes no request of its own                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| hooks run through `$SHELL -lc`, and through `cmd.exe` on Windows | each command starts its script through `bin/loom-node`, which finds Node 18+ on `PATH`, under a version manager or in the usual install directories; on Windows `commandWindows` runs `node` from the system `PATH`. Codex reads it from 0.131; an earlier build on Windows runs the `sh` command through `cmd.exe`, where it fails, so Windows needs Codex 0.131 or later                                                                                                                                                                                                                                                 |
| no install-time option                                           | `LOOM_MODE=memory` or `LOOM_MODE=code` runs one plane's hooks ([modes](claude-code.md#modes)); the bundled MCP entry lists the same tools in every mode; `LOOM_TEST_GATE=stop` turns on the [test gate](claude-code.md#the-test-gate)'s hold of a stop, which is off by default; `LOOM_CODE_PRIMER_BUNDLE`, else `code_primer_bundle` in `plugin-defaults.json`, sets the [primer bundle](claude-code.md#tuning-knobs)                                                                                                                                                                                                     |
| a hook's `systemMessage` is not shown                            | the session-start notice is the first line of the primer's needs-attention section, `Tell the user once: …`, for the agent to pass on ([needs attention at session start](claude-code.md#needs-attention-at-session-start)); the notice of the questions agents asked the user names only the Loom dashboard, where the user answers them; the file context's notice that a repository's Markdown files are not documents is `Tell the user once: …` after the block, with the agent's own instruction on the next line, which it does not relay                                                                           |
| out-of-date memories                                             | one out-of-date memory prints in the needs-attention section, under its question; where a due recording, `record_sessions`, lost-start-write or code-recording notice takes the section's first line, the memories stay in the primer with their label ([needs attention](claude-code.md#needs-attention-at-session-start))                                                                                                                                                                                                                                                                                                |
| Codex's own memories                                             | with `features.memories` on and rollout summaries in its memories folder, session start counts them and tells the user once how to switch them off; `LOOM_NATIVE_MEMORY=both` or `"native_memory": "both"` in `~/.loom/config.json` drops the line and keeps the notice for a new turn-on ([needs attention](claude-code.md#needs-attention-at-session-start))                                                                                                                                                                                                                                                             |
| no `capture_review` option                                       | [capture review](claude-code.md#capture-review) is turned on by `LOOM_CAPTURE_REVIEW=on`, by `capture_review` in `~/.loom/config.json`, or by saying "hold Loom memories" in a session; its notice is the section's `Tell the user once: …` line, then the agent's waiting line and, at most once a session, the line a reply ends with                                                                                                                                                                                                                                                                                    |
| identity                                                         | run ids are `cx-<session_id>`, the default agent is `codex`, session memories carry `source:codex`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

SessionStart fires on `startup`, `resume`, `clear` and `compact`; the primer is printed
to stdout, which Codex adds as developer context. Every command in `hooks/hooks.json`
names the client as the script's third argument (`… PostToolUse codex`).

## Documents that cover a file

The file hook prints the document sections that cover a file the agent reads, and
compares a section of the checkout's own repository with your copy before it prints it,
as [under Claude Code](claude-code.md#hook-context-does-not-appear). From a terminal,
`loom docs covering <path>` lists the sections that cover a file, `--symbol <name>` those
that describe a symbol, and `--changed` those that cover each file the branch changes
([`loom docs covering`](../living-documents.md#from-a-terminal-loom-docs-covering)).

## Skills

The plugin carries `loom-memory`, `loom-code`, `loom-mentor`, `loom-optimize`,
`loom-promote`, `loom-session`, `loom-setup`, `loom-status`, `loom-switch` and
`improve-loom-for-my-repo`, described in [claude-code.md](claude-code.md#skills). Codex
loads them from the plugin; invoke one by name (`$loom-status`) or let its description
trigger it. `loom-switch` never loads on its own: only `$loom-switch <switch>` runs it.
`loom-code` asks the agent to run `loom docs check --changed` before it pushes a change to
Markdown that names code, and to fix what it counts
([from a terminal](../living-documents.md#from-a-terminal-loom-docs-check)).

## Off the record

A `loom:` switch typed as a prompt's first line steers one session: `loom: off-record`
keeps the rest of it out of Loom until `loom: on-record`, `loom: no-recall` answers one
prompt without recall, and `loom: help` says where the session stands. Codex cannot block
a prompt, so the plugin tells the agent to reply with the switch's answer. The switches,
what they stop and what they do not are in
[off the record](claude-code.md#off-the-record); they take effect once the plugin's
hooks are [approved](#approve-the-hooks).

## AGENTS.md

With the plugin, run the `loom-setup` skill (`$loom-setup`) once in each repository. Where
prompts get no code pointers it
writes [the instruction block](claude-code.md#the-instruction-block) into `AGENTS.md` at
the repository root; without that block the agent rarely searches Loom's code index. It
writes nothing under `LOOM_MODE=memory` or in a checkout no index holds, and says why.
Codex has no install option, so the variables decide
[what a prompt gets](claude-code.md#what-a-prompt-gets): `LOOM_PROMPT_PACK` is `auto`
when unset, which adds the code index's pointers to each prompt where the Loom the session
talks to holds the checkout's own repository and sends no prompt text to the code index
elsewhere, `on` or `off`; `LOOM_PROMPT_RECALL` sets the memory recall and
`LOOM_PROMPT_CONTEXT=off` stops both. A prompt that asks about past sessions ("why did we",
"last time") also gets the past-session turns that hold its words, on at most three prompts
a session, as [under Claude Code](claude-code.md#claude-does-not-call-loom-tools).
`LOOM_PROMPT_PACK=off` is the one line that turns the pointers off. Where prompts get pointers the skill writes no block and removes the one it
finds: the pointer block of a search answer says what to do with it. Run the skill again
after setting or
unsetting the variable or
once the repository's index is ready; `LOOM_PROMPT_CONTEXT` does not change the block.
`$loom-setup --remove` takes the block out, and the `loom-status` skill warns when a
checkout lacks the block it needs. Where prompts get pointers it warns of a block the
file holds: any block under `LOOM_PROMPT_PACK=on`, and with the variable unset or `auto`
only one that is not the current text. Where the repository's own Markdown files are not
Loom documents, the skill relays the server's `loom:` notice
[as under Claude Code](claude-code.md#the-instruction-block) and never turns them on
itself: an admin of the repository runs `loom docs enable --repo <repo>` in their own
terminal ([turning them on from a terminal](../code-index/repositories.md#turning-them-on-from-a-terminal)).

Codex without the plugin reads the longer block in
[agent instructions](agent-instructions.md) from `AGENTS.md` at the repository root: that
block names the repository's namespaces, so it does not belong in the global
`~/.codex/AGENTS.md`.

## Headless

The hooks run under `codex exec` when the plugin is installed for the user running it.
To point one run at a server without the plugin's entry:

```bash
codex exec --json \
  -c 'mcp_servers.loom.url="https://loom.example.com/mcp?toolset=coding"' \
  -c 'mcp_servers.loom.bearer_token_env_var="LOOM_API_KEY"' \
  "summarise what we decided about retries"
```

Codex cuts a long `loom_code_read`, `loom_code_rename_plan` or `loom_op` reply to its
default output limit unless the run also passes
`-c 'mcp_servers.loom.tools.<tool>.output_token_limit=25000'` for each of them.

Normal coding work needs only `?toolset=coding`; add `&schema_profile=compact` for a
smaller tool listing. An entry with only `url` and `bearer_token_env_var`, like the one
above, sends no `X-Loom-Code-Scope` header and keeps every tool of the roster. An entry
that also keeps the plugin's `http_headers_helper` sends the header for the checkout's
repository, and with `&schema_profile=compact` on its URL lists the code tools alone
([MCP reference](../../reference/mcp.md#endpoint)); a prompt that recalls or saves memory
through such an entry leaves `schema_profile` off the URL.
The [headless bots guide](../../guides/headless-bots.md) covers scheduled and CI runs.

`codex exec` gives a hook nothing that tells it from an interactive session. With
[capture review](claude-code.md#capture-review) on, a run's reply can end with Loom's
line about memories waiting for review, which costs the run one more model request: set
`CI=true` in the run's environment, or run it in agent mode, and no such line is added.

## Checking it works

- `codex mcp list` shows `loom`; the first tool call turns the token's row green on the
  dashboard's **Settings → Tokens** tab.
- After one session: the dashboard's Conversations page shows the conversation (when logging
  is on for the namespace), `run.get` on `cx-<session_id>` shows the run's observations,
  and the next primer starts from the working-memory note, unless a new session's
  checkout is on another branch than the note names.
- In an indexed checkout, the code shunt's decisions show under the client `codex` on the
  repository's **Agent use** tab on the dashboard's **Repositories** page and in
  `loom agent-use --client codex`
  ([agent use and session timelines](../code-index/agent-use.md)).
- Nothing arrives: run the `loom-status` skill. It checks the Node runtime and runs
  `bin/loom-client-status.mjs` from the plugin, with no Loom checkout or Python needed;
  its `code hook: …` lines say whether the code shunt can answer in the checkout
  ([a wrong answer from the index](../../guides/code-hook-wrong-answer.md)).
  `loom doctor --client` (operator CLI) adds the wiring checks.

## Troubleshooting

| Symptom                                        | Cause                                                  | Fix                                                                                                      |
| ---------------------------------------------- | ------------------------------------------------------ | -------------------------------------------------------------------------------------------------------- |
| MCP connection fails with 401                  | no token found by the helper                           | write `~/.loom/config.json`, or export `LOOM_API_KEY`                                                    |
| MCP connection fails with 401, hooks work      | the helper finds no Node: it gets no `LOOM_NODE`       | put Node's directory on the `PATH` Codex starts with; `$loom-status` says                                |
| "returned a reserved header"                   | this Codex build rejects `Authorization` from a helper | override with `bearer_token_env_var = "LOOM_API_KEY"`                                                    |
| tools talk to the wrong server                 | the bundled URL is not your deployment                 | the `config.toml` override above, plus `url` in `~/.loom/config.json`                                    |
| tools listed twice                             | a second MCP entry under another name                  | remove it (`codex mcp remove <name>`)                                                                    |
| `node: not found` from a hook                  | the installed plugin predates its Node launcher        | `codex plugin marketplace upgrade loom`                                                                  |
| a hook prints a `loom:` line about Node.js 18+ | the launcher found no Node 18+, or only an old one     | `LOOM_NODE=/path/to/node` where Codex starts (macOS, Linux), or `$loom-status`                           |
| hooks write nothing                            | viewer token, or the hooks read a different `url`      | writer token; check `~/.loom/config.json` and `LOOM_BASE_URL`                                            |
| Conversations page empty                       | conversation logging is off for the namespace          | the **Record conversations** switch on the dashboard's Conversations page, or `conversation.set_logging` |

## Search your past sessions

Codex uses the same hook scripts as Claude Code. Chat turns go to `conversation.append`
and are stored only when conversation logging is on. Ask the agent about an earlier
decision and read the `conversations` section of `loom_search`, then the thread with
`conversation.get` through `loom_op`. A session that was never recorded is imported
first ([import chat history](../../guides/import-chat-history.md)).

The logging switch, the `agent` `*` read, the excerpt, and what a token narrowed
below the namespace receives are the same as
[search your past sessions](claude-code.md#search-your-past-sessions) on the Claude
Code plugin. Ranking lives in
[searching past sessions](../conversations-and-sessions.md#searching-past-sessions).

## Related

- [Claude Code plugin](claude-code.md): the hook reference and every knob.
- [MCP clients](mcp-clients.md) and the [MCP reference](../../reference/mcp.md).
- [Integrations](index.md).
