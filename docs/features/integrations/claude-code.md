# Claude Code plugin

The `clickhouse-loom` plugin for Claude Code does three things in one install:

- **Mounts the Loom tools** over MCP: memory, search, the code index, and `loom_op` for
  every other operation.
- **Captures the session** through lifecycle hooks: tool calls, chat turns, a run record,
  a working-memory note, a session brief and the session's facts. The hooks make no model
  call, and the agent has nothing to remember to do.
- **Steers the agent to the code index** inside a Loom-indexed repository. A whole-file
  read of a file over 800 lines is refused with the file's declarations, and a one-file
  grep for a symbol with its definition. An edit gets the file's rules before it, and its
  blast radius and the tests linked to the file after it.

Installed for one of the two, memory or the code index, it does only that one's part
([Modes](#modes)).

Source: `integrations/claude-code-plugin/`, Node ESM scripts with no dependencies. The
Codex build runs the same scripts; see [codex.md](codex.md).

## Project instructions for MCP-only sessions

An MCP connection makes tools available; it does not require the agent to choose
them. When using Loom without the plugin's routing hooks, add retrieval guidance
to the project's existing `CLAUDE.md`. Preserve its other instructions and name
the paths the index actually covers:

```markdown
When Loom MCP is configured, use its tools for supported context lookups:

- loom_code_search for behavior; loom_code_symbol for a definition or path:line;
  loom_code_outline for structure; loom_code_grep for text; loom_code_callers for callers.
- Read returned bodies and linked lessons before retrieving more. Follow named
  callees with loom_code_symbol. Discover deferred tools with ToolSearch.
- Use loom_search for relevant history, decisions and documents. Check source
  references, freshness and code-link state before relying on a recalled fact.
- Avoid repeating a successful Loom lookup locally. Explain missing context
  before falling back. Use local tools for unindexed or edited files, editing,
  tests, builds and Git, or when Loom is unavailable.
  When Loom is absent, use the available local tools. Skip retrieval when the
  conversation already contains the evidence needed.
```

This guidance leaves the agent in charge of its solution and verification. It
does not guarantee tool selection or fewer calls. Inspect the session trajectory
to distinguish successful retrieval, tool errors and local fallback.

The [software factory template](../../../examples/software_factory/harbor/project-guidance.md)
is shared across its five arms, including the baseline without Loom. Its protocol
retains the exact instructions and their hash. Keep these instructed measurements
separate from measurements with no project guidance.

## Data handling

This section covers the Claude Code plugin and the Codex plugin, which run the same
scripts; Codex wires all but the token-usage hook. The hooks and the plugin's scripts send
data only to the Loom server the plugin is configured with; the two skills named at the
end of this section are the exceptions. The plugin sends:

- whatever the agent passes to a Loom MCP tool: memories it saves, search and code
  queries;
- the repository's identity. The owner and name of each git remote go to `code.repos`
  to find its code index, with the host of a remote on github.com;
  [the MCP entry](#the-mcp-entry-and-its-header-helper) says which of them the server
  names to GitHub. The owner and name of the matched remote go with every
  observation, run record and session brief; the branch and `HEAD` commit go with each
  brief, and the absolute working directory with the run record. Observations and session
  memory are tagged with the checkout's directory name and a hash of the repository, and
  observations also carry the working subdirectory. A remote's URL is read without any
  user info it holds (`user:password@`), so none of it is sent, stored or shown;
- prompts: the first 2,000 characters (20,000 to the code index), to fetch recalled memories for them
  (`context.pack`) and, where this Loom holds the checkout's own repository in its code
  index, to search that index (`code.search`; `prompt_pack=off` stops it);
  `LOOM_PROMPT_CONTEXT=off` stops both, and the server keeps the text of a code-index
  search for 180 days ([what a prompt gets](#what-a-prompt-gets));
- each tool call's input, output or error (`observe.record`), and the paths of files read
  or edited, for the code shunt, file rules and blast radius; a symbol name taken from a
  redirected grep pattern (`code.symbol`); and the search query of a `gh` issue search the
  tracker shunt answers (`tracker.duplicate_check`), with the owner and name of a repository
  the command names (`code.repos`);
- for each file read or search in an indexed repository that the code shunt checks, the
  tool name, file path, line range and search pattern (secrets redacted), what the hook
  did and why, an estimate of the tokens the call let into the context or its answer did,
  and the session it belongs to (`code.hook_events`; `LOOM_SHUNT_REPORT=off` stops it);
- chat turns (`conversation.append`), which the server stores only when the namespace has
  conversation logging on;
- the session's turns, in windows of up to 200 as the session goes, to
  `memory.set_from_messages`, which keeps them as source evidence for the facts it
  extracts whatever the logging setting is, with up to
  80,000 characters of the session's Loom tool arguments and results, and with the paths
  and last-write times, never the content, of the checkout's files that changed since
  the session began: tracked files and untracked files git does not ignore, whatever
  wrote them, at most 50. A tracked file of code also carries the names of the
  definitions its changed lines are in, at most four of 120 characters each, read from
  the hunk headers and the added definition lines of `git diff -U0`
  (`LOOM_SESSION_MEMORY=off` stops all of it);
- for a whole pytest run of one test file that passed, the file's path in the checkout,
  the number of cases it collected and the seconds it and a filtered run of it took, to
  `memory.set` at the session's end, as one memory row a repository, which a run of a
  minute or more starts; a session that has the test report reads that row with one
  `memory.get` at a bug report, unless it keeps the row it read in that checkout
  ([what a whole run costs](#what-a-whole-run-costs); `LOOM_TEST_REPORT=off` stops both,
  `LOOM_SESSION_MEMORY=off` the write, and `LOOM_PROMPT_CONTEXT=off` the read and with it
  the write; Claude Code only);
- for a flag a session added to a command it had already run, the program's name, three
  counts of sessions and the flag's word or a hash of the program's name and the word,
  to `memory.set` at the session's end, as one memory row a repository; a session reads
  that row with one `memory.get` at a bug report, unless it keeps the row it read in that
  checkout ([command conventions](#command-conventions); the same switches, and
  `LOOM_PROMPT_CONTEXT=off` stops the count too; Claude Code on a POSIX host only);
- for a shell call that took a minute or more, the names of the programs it ran, each
  with the bare words after it, and seconds, to `memory.set` at the session's end, as
  one memory row a repository; a session reads that row with one
  `memory.get` at a bug report, unless it keeps the row it read in that checkout
  ([command cost](#command-cost); the same switches; Claude Code on a POSIX host only);
- a run record (the first prompt as its goal, the last reply) and a working-memory note
  (goal, git status, files edited, the last check's command, result line and the
  output lines that name what failed, last reply);
- the run's live state (`run.begin`, `run.progress`): the repository as
  `host/owner/name`, the branch, the `HEAD` commit and its merge base with the remote's
  default branch; whether a turn is open; whether the session waits on a permission prompt
  or on a question it asked; what the last tool call did in a few words (`last_action`:
  `ran pytest`, `edited app/models.py`, a tool's name, never a command's arguments); and,
  where the namespace has conversation logging on, the first sentence of the reply that
  ended the turn as `doing`, redacted and cut to 300 characters, with none sent while
  logging is off. A session off the record sends only the turn and the wait
  (`LOOM_RUN_LEDGER=off` stops all of it). `run.begin` also says whether the run shares
  its presence, which is on only after the session start told you who sees it
  ([who sees a run](../runs.md#who-sees-a-run); `run_presence=false` turns it off);
- the files the session changes, to `run.intent`, where the server serves it: the
  checkout-relative path of each file an edit changes, once per run, before the file's
  first edit or, where the server's `run_intent_hook` is off, after it, and the files a
  `git mv` or `git rm` moved or removed; and, after an edit in an indexed checkout, the
  outline of that file's uncommitted diff (paths, hunk ranges and function names), from
  which the server records the symbols the edit touches. Readers of the run's namespace
  see the paths and symbols, and so do the people who see the run's presence. A session
  off the record sends none, and one that went off the record sends no diff outline for
  the rest of its life, only the paths (`LOOM_RUN_LEDGER=off` stops all of it);
- the answers you give to the agent's own questions in a session (Claude Code's
  AskUserQuestion), to `decision.record`, one decision a question: the question, the label
  you chose or the words you typed, the other options and the chosen option's description,
  redacted. Each is a decision of the namespace: every reader of the namespace sees it, also
  while conversation logging is off; deleting the namespace's data removes it, deleting your
  own data or the session's does not, and the next answer to the same question in the
  namespace, from any session, replaces it. A session off the record sends none, and while
  the namespace's logging is off none is sent until a session start told you so once
  ([needs attention at session start](#needs-attention-at-session-start));
  `capture_asked_decisions=false` (or `LOOM_CAPTURE_ASKED_DECISIONS=off`), code mode and
  `LOOM_RUN_LEDGER=off` each stop it;
- the checks the session's shell calls ran, to `run.progress` as each call ends and again
  to `run.complete` at the session's end: each check's name, such as `pytest` or
  `go test` and never a command's arguments, its result, the runner's summary line
  (`1 failed, 12 passed in 0.52s`), redacted and cut to 300 characters, and the command,
  redacted and then cut to 300 characters from the part that runs the check. A check is
  read from a summary line pytest, unittest, vitest, ruff (where the command runs ruff) or
  mypy printed, or from the exit status of a command such as `go test`, `cargo test`,
  `npm test`, `tsc`, `eslint`, `make test`, `make lint` or one `LOOM_CHECK_COMMANDS`
  names. Readers of the run's namespace see them ([checks](../runs.md#checks)). A session
  off the record sends none (`LOOM_RUN_LEDGER=off` stops all of it);
- the commits and pull requests the session made, to `run.progress` as each shell call
  ends and the commits again to `run.complete` at the session's end: after a `git commit`,
  the `HEAD` commit read back from git, never git's output, with its full sha, branch,
  subject, redacted and cut to 200 characters, and committer time; after a `git push`
  and at the session's end, the commits the checkout's committer (or, at a push, an
  address the command names, such as `git -c user.email=…`) made since the run began
  that the trunk (`origin/HEAD`) does not hold, at most 50; and after a `gh pr create`,
  the number of the pull request it printed, when that pull request is in the run's
  repository, with the head branch the call names, else the checkout's. The plugin reads
  no pull request's body. Readers of the run's namespace see the commits and the pull
  request numbers ([commits and pull requests](../runs.md#commits-and-pull-requests)). A
  session off the record sends none, and one that went off the record sends no commits at a push or at its
  end, and after a commit only one made after it came back (`LOOM_RUN_LEDGER=off` stops
  all of it);
- a session brief at each compaction and at session end: the client's compaction summary
  of the whole context window (up to 15,000 characters) and a log of the session's events,
  with each ask and reply, command, file read or edited, search pattern, web address or
  query, subagent prompt, error, todo list, other tool's name, check (its command, result
  line and the output lines that name what failed), and pull request and commit
  identifier. The server stores none of it, summary or log, when the namespace has
  conversation logging off (`LOOM_SESSION_BRIEF=off` stops sending it);
- token usage and the model name (Claude Code only);
- after each edit in an indexed checkout, the outline of that file's uncommitted diff
  against `HEAD`, to `code.impact` (`LOOM_BLAST_RADIUS=off` stops it);
- the first time a session changes a file in an indexed checkout, with an edit tool or a
  shell command that names it, the outline of that file's uncommitted diff, to
  `code.test_gate` (`LOOM_TEST_GATE=off` stops it). Where the install turns the gate's
  stop on (`stop_test_gate`), it goes once more at the Stop of a
  session that ran no test since its last code change, for the files it changed. With
  `LOOM_TEST_GATE=block` the outline goes at Stop only, for the files the session changed,
  or for the whole uncommitted tree when the client gives no transcript. A diff's outline, up to 200,000
  characters, is its file paths, its hunk line ranges and, in a code file, the last
  identifier before the first `(` of each hunk header's context, usually the enclosing
  function's name. Git takes that context from a line above the hunk in the old file,
  which an earlier hunk of the same diff may have changed; no other part of a changed
  line is sent;
- with no credential, at the first session, your OS user name and host name, to request a
  self-signup token (refused unless the server allows self-signup; `LOOM_AUTO_SIGNUP=off`
  stops it);
- in agent mode, the workload's identity token and `LOOM_CLIENT_ID`, to the server's
  `/oauth/token`, in exchange for a Loom token.

The plugin's [mode](#modes) narrows the list. In `code` mode the hooks send no tool call's
input, output or error, no chat turn, no answer as a decision, no session turns for
extraction and no list of changed files, no test run's cost, no working-memory note and no
brief, and fetch no
recalled memory. They
still send each prompt's text as a code-index search where the checkout is indexed
(`code.search`; `prompt_pack=off` stops it), the run record (the first prompt and the last reply;
`LOOM_RUN_LEDGER=off` stops it), token usage and the model name (`LOOM_USAGE=off` stops
it), and the code-index items above: a redirected grep's symbol, the read and grep
records, diff outlines and the repository's identity.
In `memory` mode they send nothing to the code index: no remote's owner and name to
`code.repos`, no redirect, no read or grep record and no diff outline.

[What the hooks do](#what-the-hooks-do) lists the hooks behind these requests. A
client-side redaction removes common credential shapes from the prompts, tool calls, turns,
run records, notes and briefs the hooks send. It is best effort, not a guarantee. MCP tool
arguments and a brief the `loom-session` skill saves are sent without it.

The server keeps this in its own databases (ClickHouse, and Postgres when the operator
stores memories there). It passes text to an LLM or embedding provider only if its
operator configured one ([models and keys](../../getting-started/models-and-keys.md)).
Deleting data is covered in [retention and erasure](../memory/retention-and-erasure.md).
Users whose grants allow them to read a stored row, and the server's operator, can read
it. [Namespaces and sharing](../namespaces-and-sharing.md) describes access control.

The plugin keeps the token it saves (a copy of the one the hooks were given, or a
self-signup token, in `~/.loom/config.json`; in agent mode the exchanged one in
`~/.loom/agent-token-<hash of LOOM_CLIENT_ID>.json`) and its other state in `~/.loom/`,
mode 0600, until you remove it.

Its files in the system temp directory, which can hold prompt and reply text, are
also mode 0600. After a tool call and at the end of a reply one of them holds the
event as the client sent it, tool input and output included and not yet redacted,
until the process that records it has finished. A queued write or event whose
process stopped before sending it stays until you replay or delete it;
`loom-status` counts these and names the directory. A write the
server refuses, or that cannot reach the server, is discarded. Chat turns that fail
are sent again at the end of the next reply, and a brief's events at the next brief
save. At session start the plugin tries to remove other state files untouched for a
day. They can remain longer, especially when no new session starts. The code hook's
record of the reads and searches it checked (paths, line ranges and search patterns, no
prompt or file content) stays until the server has stored it, at most seven days
(`LOOM_SHUNT_REPORT=off` keeps none).

Under `~/.loom/state/` the plugin keeps one small file for each notice shown once and each
attention line shown weekly, per server, org and namespace: when it was shown, with a
count or a version. It holds no prompt or memory content
([needs attention at session start](#needs-attention-at-session-start)).

The [off-the-record switches](#off-the-record) keep four more kinds of file, none with
prompt or memory content, each mode 0600. `~/.loom/state/sessions/<hash>.json`, one per
session, holds its off spans, its transcript path, the session it continues, the time
before which its history was copied, a pending `loom: no-recall` and a hash of the text
typed after each `loom: on-record`. One whose session never went off is removed after 90
days untouched; one that ever went off stays until you remove it. Under Codex,
`~/.loom/state/hooks/` holds one empty file per hook script and event, one for the last
Loom tool call and one for the last session whose first prompt found no record, whose
times tell `loom-status` which hooks Codex has run; they stay until you remove them. Such
a session also has an empty `loom-unrecorded-<hash>` file in the system temp directory,
which the stale-state sweep removes a day after its last prompt. Where a session's record
cannot be written, `loom-offhold-<hash>.hold.json` in the system temp directory holds the
session ID, the transcript path and the off spans. `loom: on-record` removes it; otherwise
the stale-state sweep removes it once it is a day old and the transcript it names is gone,
and always after 90 days.

In a checkout that configures pytest, one more file in that directory, mode 0600, holds
the result of the session's last pytest run as pytest writes it (test names, failure
messages and tracebacks): the plugin adds its result-file option to `PYTEST_ADDOPTS` for
the session's shell commands so that pytest writes it. The file is sent nowhere and is removed when the
session ends; a digest of at most 700 characters, redacted, goes to the model after a
failing run whose output was cut, and what a slow whole run of one test file cost goes to
memory, as listed above ([the test report](#the-test-report); `LOOM_TEST_REPORT=off`
stops both).

In Claude Code, a session start also adds one line to the file Claude Code names in
`CLAUDE_ENV_FILE`, which sets `LOOM_RUN_ID` to the session's run id (`cc-<session id>`,
or the id `run.begin` answered) for the session's shell commands, except on Windows, with
`LOOM_RUN_LEDGER=off`, or for a session that starts off the record. When Claude Code
started with `LOOM_RUN_ID` set to a run id, as a script that begins a run and starts the
agent sets it, the line sets that id instead, also at a resume. The plugin sends the
variable nowhere. In a repository where
`loom git-hook install` added its block, git writes the id into each commit message the
session makes, as a `Loom-Run:` trailer that goes wherever the commit is pushed
([the Loom-Run trailer](../runs.md#the-loom-run-trailer)).

Every SessionStart, in Claude Code and in Codex and in every mode, also writes
`loom-mcp-project-<hash>.json` in the system temp directory (normally
`/tmp/loom-mcp-project-<hash>.json` on Linux), mode 0600. It holds the checkout's
absolute working directory, session ID, native client PID, parent PID, process name and
OS process creation marker. It contains no credential or transcript. The next start of
the same client process reads the session ID in it, so a `/clear` of a session that is
off the record starts off, and `bin/loom-brief.mjs` reads it to find its session. Where
the memory plane is on, or the code plane is on and `LOOM_MCP_CODE_SCOPE` is not off,
Claude Code's MCP header helper uses it to find this client's checkout, its code
namespace and its repository. It survives SessionEnd. A later SessionStart checks a file
that is over 12 hours old, removes it once its client has exited and refreshes it while
the client runs. This is best-effort cleanup, with no deletion deadline.

To match that native client identity, the plugin reads `/proc/<pid>/stat` and
`/proc/sys/kernel/random/boot_id` on Linux. On macOS it runs:

```sh
ps -p <pid> -o ppid= -o lstart= -o ucomm=
```

On Windows it resolves `System32\cscript.exe` under the absolute, drive-qualified
`SystemRoot` from the parent OS environment. It runs that host with
`//nologo //E:JScript //B`, the plugin's `assets/mcp-project-win32.js` file and the
validated PID as separate arguments. Missing or malformed `SystemRoot` supplies no
scope; the executable is never searched for in the checkout. That static helper queries
local WMI for `Name`, `ParentProcessId` and `CreationDate`. It requires exactly one
result and returns the name, parent PID and an exact UTC FILETIME creation marker. A
blocked script host or WMI query supplies no checkout scope; the plugin does not enable
components or change scripting policy.

Each subprocess has a one-second timeout and a 16 KiB output limit. These queries read
the process name, parent PID and creation marker, without collecting process command
lines or environments. The header helper checks at most three ancestors, through known
shells to the nearest client, and waits nominally 1.5 seconds for its checkout context
(`LOOM_MCP_CONTEXT_WAIT_MS`); one process query can finish after that interval.
SessionStart's cleanup queries the client of a context file over 12 hours old, at most
three per start and each file at most twice a day. A `node` launcher that starts Node as
a child process instead of replacing itself puts a process the walk does not know
between the client and the hooks; the context then matches nothing, and the connection
gets no implicit code scope. Codex's fixed MCP entry reads no context file and makes none
of these queries; Codex's SessionStart and `loom-brief` make them as in Claude Code.

Two skills reach other services, each only when you ask for it. The `loom-status` skill
can install Node.js from NodeSource through apt, dnf or yum, or from apk or Homebrew, and
runs that installer only after you agree. The `improve-loom-for-my-repo` skill searches
the ClickHouse/loom GitHub issues for each finding it reports and, after you approve,
files its report there, or adds it as a comment on the issue that already reports it. The
issue is public, and holds the report as shown to you: the server version, namespace,
indexed commit and how much of the repository is indexed, and for each finding a
reproduction with its queries, symbols and file names.

### Off the record

Type a switch as the first line of a prompt, alone or with the prompt after it, on its
line (`loom: off the record, fix the login bug`) or on the next. Plugin 1.2.274 and later
read them, in Claude Code and in Codex:

| Switch             | What it does                                                                              |
| ------------------ | ----------------------------------------------------------------------------------------- |
| `loom: off-record` | keeps the rest of this session out of Loom, from this prompt on                           |
| `loom: on-record`  | puts the session back on the record from this prompt                                      |
| `loom: no-recall`  | answers this prompt, or the next one when typed alone, with no recall and no file context |
| `loom: help`       | says what the switches do and where this session stands                                   |

`/clickhouse-loom:loom-switch <switch>` in Claude Code and `$loom-switch <switch>` in
Codex do the same. Only the person sets a switch: no op and no tool sets it, and the agent
cannot. Where memory is on, the primer of every session tells the agent the switches, so
an agent asked not to save or recall something gives you the line to type. A switch typed
alone is answered by the plugin (Claude Code blocks the prompt and shows the answer; Codex
tells the agent to reply with it); with a prompt after it, the prompt runs without the
switch. In Codex, and with `/clickhouse-loom:loom-switch` in Claude Code, the agent starts
its reply to such a prompt with the switch's answer; where the session is on the record
after the switch, Loom's search leaves that reply out as Loom's own words. `loom: off`,
`loom: on` and `loom: help` followed by more text on their line, a near miss such as
`loom: offrecrd`, and a mistyped `off-record` or `no-recall` with text after it on its
line, such as `loom: of-record keep this`, are refused with a list of the switches; so is
a line that starts with a one-edit typo of `off`, such as `loom: of course`. The refusal
quotes only the switch word or the mistyped words, never the text after them. Loom keeps
none of a refused line: with more lines after it, only those lines are sent to Loom.
Claude Code blocks a refused line typed alone; Codex cannot block a prompt, so there the
agent sees the line and replies with the refusal. With more lines after it, the agent sees
the whole prompt in both. A `loom:` line that names no switch is passed to the agent as
typed.

While a session is off the record, its hooks send nothing it says or does: no capture,
no conversation turn, no recall or file context, no session memory, brief, working-memory
note or token usage. The run ledger keeps one mark of the session: a `run.begin` whose
goal reads `(off the record)` and a `run.complete` with no final response, both with
`metadata.off_record`. The Runs page never folds such a run: it shows an
**Off the record** badge and reads the goal as "Goal withheld: off the record". The
agent's Loom tool calls are denied with a line that says nothing was sent;
`bin/loom-brief.mjs` refuses with the same line. Nothing from
the time a session was off is sent later: a turn timed inside an off span, a turn after an
`off-record` line, and a compaction summary written after a session first went off are
left out of every later send. A fork or a `/clear` of a session that is off starts off.

Off the record is a client-side guardrail, not a security boundary: the plugin stops
sending, but the server cannot know that a session is off, and a client without the
plugin's hooks, or with hooks Codex does not trust, still sends.

What off the record does not stop:

- Claude Code auto memory and Codex memories;
- another terminal's session, which has a record of its own;
- an agent that holds its own Loom token and calls Loom outside the plugin;
- a plugin older than 1.2.274, which does not read the switches;
- `loom-brief` run where it cannot find its session;
- in a repository where `loom git-hook install` added its block, the commits of a session
  that went off the record after it started: its shell keeps `LOOM_RUN_ID`, so they still
  name its run in a `Loom-Run:` trailer ([the Loom-Run trailer](../runs.md#the-loom-run-trailer));
- in Codex, a `/clear` before the first prompt of a resumed session: Codex runs the
  session start with a session's first prompt, so nothing in that Codex process named the
  off session, and the session `/clear` starts is on the record.

Codex runs a plugin hook only once you trust it (`/hooks`). Until the prompt hook is
trusted, no switch gets an answer: `loom: off-record` takes effect only when the capture at
the end of the reply finds the line, after what the agent's tool calls sent before then,
and `loom: on-record` does nothing, so the session stays off until you trust the prompt
hook and type it again. Until the tool hold is trusted, the agent is only told at each
prompt not to call Loom tools. Until the start hook is trusted, a fork or a `/clear` of an
off session starts on the record. The `hooks` row of `loom-status` names a Loom hook Codex
has not run. When Loom gives no answer to a switch, Loom's MCP primer has the agent tell you
that it has not taken effect and that the hooks may be untrusted (`/hooks`) or the
plugin too old.

The session's record lives in `~/.loom/state/sessions/`. A session whose record cannot
be read is off the record. Where the record cannot be written, the switch holds the
session off through a file in the temp directory, and the answer says it lasts only
until the session ends or the temp directory is cleared. Where that file cannot be written
either, `loom: off-record` changes nothing and the prompt typed after it is not run: Claude
Code blocks it, and Codex tells the agent not to carry out the prompt and to reply with
Loom's line alone.

## Requirements

- A reachable Loom server ([quickstart](../../getting-started/quickstart.md)).
- Claude Code 2.1.139 or newer, the first that runs a hook's `args` with no shell. An
  older one drops them and runs `node` with the hook's payload as its program: every hook
  fails with a `SyntaxError`. Claude Code reads a repository's `AGENTS.md` from 2.1.277
  (2.1.281 on every model provider): on an older client, a repository that keeps
  [the instruction block](#the-instruction-block) in `AGENTS.md` needs a `CLAUDE.md` that
  imports it.
- Node.js 18 or newer as `node` on the `PATH` Claude Code starts with. Every hook is
  `node` with the script's path as its argument, which Claude Code spawns with no shell,
  and the MCP header helper is `node "${CLAUDE_PLUGIN_ROOT}/bin/loom-mcp-headers.mjs"`.
  That `PATH` is Claude Code's own: started from a terminal it is the shell's, but
  started from the Dock or a desktop launcher on macOS it is only
  `/usr/bin:/bin:/usr/sbin:/sbin`, which holds no Node from Homebrew, the nodejs.org
  installer or a version manager. Then set `PATH` in the `env` block of the
  `settings.json` in `~/.claude`, or in the folder `CLAUDE_CONFIG_DIR` names, to the
  whole search path with that Node's directory first, such as
  `"PATH": "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"`.
  The `env` block applies to every Claude Code session, terminal ones too, so it needs
  the whole path, not only Node's directory.
  If a hook says `node` was not found, run the `loom-status` skill; it diagnoses
  read-only and offers to install Node, running the installer only when you say yes.
- Supported platforms: macOS (Apple silicon, Intel), Linux (x86_64, arm64; glibc or musl;
  WSL 2 included) and Windows (x86_64, arm64), with or without Git Bash: the hooks need no
  shell, and the header helper runs under `sh` on macOS and Linux and `cmd.exe` on
  Windows. A hook that finds no `node` lets the session continue; Claude Code shows it as
  a hook error. Without Git Bash, commands run through Claude Code's PowerShell tool are
  captured and the test gate reads the paths they name.
- A **writer** token for the namespace the session writes to. A viewer token lets the
  tools read, but the server refuses every capture.

## Install

The install steps are in [connect a coding agent](../../getting-started/connect-a-coding-agent.md).
In short:

```bash
claude plugin marketplace add ClickHouse/loom        # or a path to a local clone
claude plugin marketplace update loom                # one added before may not list clickhouse-loom
claude plugin install clickhouse-loom@loom \
  --config "server_url=https://loom.example.com/mcp?toolset=coding&schema_profile=plugin" \
  --config token=<writer JWT>
```

The plugin name is `clickhouse-loom`. An install listed as `loom@loom` gets no updates; replace it with
`claude plugin marketplace update loom && claude plugin uninstall loom@loom && claude plugin install clickhouse-loom@loom --config "server_url=<endpoint>"`, with a `--config` for each other option that was set, `token=…` too if one was set: the uninstall deletes the plugin's options. If your organization's managed settings keep `clickhouse-loom@loom` off, ask whoever sets them to turn it on first: the move would leave no plugin.

Install either this plugin or `loom-code-skill`, not both; the plugin already ships the
`loom-code` skill. Update with `claude plugin update clickhouse-loom@loom`: hooks ship with the
plugin, not the server.

| Option                    | Default                                                                                                                          | Meaning                                                                                                                                                                                                                                                                                                                     |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `server_url`              | `$LOOM_BASE_URL/mcp?toolset=coding&schema_profile=plugin`, else `http://localhost:7777/mcp?toolset=coding&schema_profile=plugin` | Full MCP endpoint; include the proxy prefix and desired toolset. The default is used as written, so set `LOOM_BASE_URL` with no trailing slash                                                                                                                                                                              |
| `token`                   | empty                                                                                                                            | a writer JWT, stored as a sensitive value                                                                                                                                                                                                                                                                                   |
| `local_first`             | `false`                                                                                                                          | `true` stands the code shunt down (same as `LOOM_CODE_LOCAL_FIRST=on`)                                                                                                                                                                                                                                                      |
| `prompt_pack`             | `auto`                                                                                                                           | `auto`, `on` or `off`: the code index's pointers for a prompt, at `auto` where this Loom holds the checkout's own repository (same as `LOOM_PROMPT_PACK`; [below](#what-a-prompt-gets))                                                                                                                                     |
| `prompt_recall`           | `first`                                                                                                                          | `first`, `on` or `off`: the memory recall for a prompt (same as `LOOM_PROMPT_RECALL`)                                                                                                                                                                                                                                       |
| `prompt_context`          | `true`                                                                                                                           | `false` stops everything the plugin adds to a prompt: code pointers, a bug report's test cost, command conventions and command cost lines and memory recall (same as `LOOM_PROMPT_CONTEXT=off`)                                                                                                                             |
| `stop_test_gate`          | `false`                                                                                                                          | `true` holds the end of a session that changed code and ran no test since, once (same as `LOOM_TEST_GATE=stop`; [the test gate](#the-test-gate))                                                                                                                                                                            |
| `record_sessions`         | `false`                                                                                                                          | `true` keeps full session transcripts in a namespace that is yours alone: the session start turns its recording on once, unless someone already set it (same as `LOOM_RECORD_SESSIONS=true`, which outranks the option; [needs attention at session start](#needs-attention-at-session-start))                              |
| `native_memory`           | empty                                                                                                                            | `both` keeps Claude Code auto memory beside Loom: no session-start line about it, and its notice only after it is newly turned on or written while off (same as `LOOM_NATIVE_MEMORY=both`, which outranks the option; [needs attention at session start](#needs-attention-at-session-start))                                |
| `capture_review`          | `false`                                                                                                                          | `true` holds the memories Loom learns from your sessions until you keep them, in a namespace that is yours alone ([capture review](#capture-review))                                                                                                                                                                        |
| `user_corrections`        | `true`                                                                                                                           | `false` stops counting [user corrections](../memory/user-corrections.md) on this machine: the session start asks for no offer and shows no counting notice, and the session capture declares none (same as `LOOM_USER_CORRECTIONS=off`)                                                                                     |
| `run_presence`            | `true`                                                                                                                           | `false` shares no presence of the runs you start from then on: the maintainers of the repository (or, as the server sets it, every reader of its code index) no longer see that they run, which files and symbols they change or their state (same as `LOOM_RUN_PRESENCE=off`; [who sees a run](../runs.md#who-sees-a-run)) |
| `capture_asked_decisions` | `true`                                                                                                                           | `false` records none of the answers you give to the agent's questions in a session as decisions (same as `LOOM_CAPTURE_ASKED_DECISIONS=off`; [data handling](#data-handling))                                                                                                                                               |
| `test_report`             | `true`                                                                                                                           | `false` stops the result-file option in `PYTEST_ADDOPTS`, the failure digest, the test cost note, command conventions, command cost and the timeout given to a whole run's shell call (as `LOOM_TEST_REPORT=off`; [the test report](#the-test-report))                                                                      |
| `code_repo`               | empty                                                                                                                            | the repository whose code index a session uses outside any git checkout, or in a checkout with no index (same as `LOOM_CODE_REPO`, which outranks the option; [the MCP entry and its header helper](#the-mcp-entry-and-its-header-helper))                                                                                  |

The endpoint query chooses the listing, for example `?toolset=coding+tracker`, and
[mode](#modes). Without a recognized toolset the server chooses its configured default.
The hooks do not infer that default.

An origin-only `server_url` needs reconfiguration with
`/mcp?toolset=coding&schema_profile=plugin` appended (after any proxy prefix). The
SessionStart hook reports an invalid endpoint. Hooks make no requests and add no test
report until the endpoint is valid, but Claude Code can still attempt an unauthenticated
MCP connection.

Claude Code asks once for optional settings. Keep the default endpoint or supply a
complete URL. An empty token uses the [lookups below](#configuration).

- **Install token and `LOOM_API_KEY`.** Claude Code gives the plugin's MCP header helper
  neither the install options nor `LOOM_API_KEY` or `LOOM_API_KEY_FILE`, so the first hook
  of a session copies the token the hooks were given (`LOOM_API_KEY`, else the option,
  else the file `LOOM_API_KEY_FILE` names) and the URL into `~/.loom/config.json` (0600).
  It does so only when no token is saved (`config.json`, `~/.loom/token`), and never
  replaces one: when the hooks use another token, from `LOOM_API_KEY` or the named file,
  the Loom tools send the saved one and the primer says to save the hooks' token in
  `config.json`.
- **No credential at all.** On a server with `LOOM_SELF_SIGNUP=open`, the first session
  signs the machine up: token to `~/.loom/config.json`, a claim code to
  `~/.loom/claim-<namespace>.txt`, and the primer says how to claim the namespace (once,
  at `/oauth/agent-claim`, with a password of your own). `LOOM_AUTO_SIGNUP=off` disables
  this. Otherwise the primer says how to get a token.
- **One MCP entry only.** Do not add a user-scope `loom` entry as well: every tool would
  be listed twice, and that copy carries no code scope.

## The instruction block

An agent follows its project's instruction file. It rarely calls a tool because a tool
listing, a skill's description or a server's startup instructions suggest it. In a
repository whose `CLAUDE.md` says nothing about Loom, the code index is connected and the
agent rarely searches it.
Setup writes the missing lines where prompts get no code pointers, and none
[where they do](#where-prompts-get-pointers). In a session in the repository, run:

```text
/clickhouse-loom:loom-setup
```

The skill runs only when you invoke it. It runs the plugin's `bin/loom-setup.mjs`, which
writes one block between two markers into the repository's `CLAUDE.md` (at the root, or
under `.claude/` where the repository keeps it there) and creates the file when there is
none. Where `CLAUDE.md` imports `AGENTS.md` with a line `@AGENTS.md`, the block goes into
`AGENTS.md`, so a repository that Codex also works in keeps one copy. A block that one of
those files already holds stays in that file. A block setup adds goes above a block
[`loom instructions sync`](agent-instructions.md#one-source-for-every-client) generated (one
that opens with a `<!-- loom-sync: generated from` line), so the copy stays below it; a
block already below one is updated where it is. Nothing outside the markers changes, apart
from the two `CLAUDE.md` cases below, the block takes the file's line endings, and no
server is called. The block applies from the next session. Commit the file: teammates get
the block from the repository.

Claude Code reads a repository's `AGENTS.md` (at the root, or under `.claude/`) only where
it finds no `CLAUDE.md` that holds text; text inside HTML comments does not count. The
rule was checked on Claude Code 2.1.333; in a session, `/context` lists the instruction
files it loaded. In a repository that has `AGENTS.md` and no `CLAUDE.md`, or one without
text, setup therefore writes the block into `AGENTS.md` and creates no `CLAUDE.md`: a
`CLAUDE.md` holding only the block would replace the repository's own instructions in
every session. Where prompts get no pointers and a `CLAUDE.md` holds only the block beside
an `AGENTS.md` with text of its own, the session-start line and `/clickhouse-loom:loom-status` say
that `AGENTS.md` is not read, and the next `/clickhouse-loom:loom-setup` deletes that `CLAUDE.md` and
puts the block in `AGENTS.md`. A `CLAUDE.md` with a line of your own stays, and so does the
rule that it replaces `AGENTS.md`: import `AGENTS.md` from it to have both read.

Claude Code has that rule from 2.1.277, and from 2.1.281 on every model provider and with
telemetry off, as the default of its **Project instructions** setting in `/config`. An
older client reads `AGENTS.md` only through a `CLAUDE.md` that imports it, and so does one
whose setting reads `CLAUDE.md` alone (`claude-md` on Claude Code 2.1.333). Setup and
`/clickhouse-loom:loom-status` read the repository's files, not the client's version or that setting:
on such a client they still write the block into `AGENTS.md` and report it as held. There,
add a `CLAUDE.md` at the root holding the line `@AGENTS.md` and commit it: every client
then reads both files, and the block stays in `AGENTS.md`. Where the setting drops project
instructions (`managed-only`), Claude Code loads no instruction file of the repository, so
no block in it reaches a session.

A file of your own ends the reading of `AGENTS.md` in the same way: a `CLAUDE.local.md` in
the repository, or a `CLAUDE.md`, `.claude/CLAUDE.md` or `CLAUDE.local.md` in a folder above
it. The `CLAUDE.md` of Claude Code's own configuration folder (`~/.claude/CLAUDE.md`, or the
folder `CLAUDE_CONFIG_DIR` names) is not such a file, also for a checkout under your home
folder: the client reads it in every checkout, and `AGENTS.md` beside it.

The client knows its own `CLAUDE.md` by the spelling of `HOME` (`USERPROFILE` on Windows)
or of `CLAUDE_CONFIG_DIR` as written, and walks up from the checkout's path as the file
system names it. A file it passes is its own where its path, or the path its symbolic links
resolve to, is that spelling: a `~/.claude/CLAUDE.md` that links to a dotfiles checkout is
its own, and so is a `CLAUDE.md` above the checkout that links to a plain
`~/.claude/CLAUDE.md`. One that reaches a dotfiles file, directly or through
`~/.claude/CLAUDE.md`, is a file of yours above the checkout. Where the spelling differs,
in letter case or through a symbolic link, the file counts as one of yours above the
checkout (checked on Claude Code 2.1.335 on macOS only).

Where a file of your own holds text, Claude Code reads the repository's `AGENTS.md` only
through a file that imports it. Setup picks the block's file from the repository alone, so
it names `AGENTS.md` on that machine too. Where a file of your own imports that `AGENTS.md`
(a line `@` and its path: from that file's folder, from the home folder as `~/`, or
absolute; not inside a fenced code block), Claude Code reads it and setup adds nothing
more. From a file above the checkout, Claude Code also follows an import whose path differs
only in letter case where the file system ignores it, but none through a linked home
folder, whether or not you approved imports from outside the checkout. From the root's
`CLAUDE.local.md` it follows an import of a path inside the checkout through a symbolic
link there or under another letter case (all checked on Claude Code 2.1.335 on macOS only).
Setup counts no other import through a symbolic link. Where prompts get no pointers and no
file of yours imports `AGENTS.md`, setup adds the line `@AGENTS.md` to the `CLAUDE.md` at
the root: it creates the file where there is none, and a `CLAUDE.md` that held only the
block becomes that one line. Your sessions then read the repository's `AGENTS.md`, which
they did not before. Every machine reads the two files, with or without a file of its own
above the checkout, so commit them together.

Where a teammate's setup wrote the block into `AGENTS.md`, your machine has such a file and
prompts get no pointers, the session-start line and `/clickhouse-loom:loom-status` say that the block
is not read and name the file that keeps it unread, and `/clickhouse-loom:loom-setup` adds the line.
`--remove` takes the block out and leaves the import line. A block in an `AGENTS.md` that
a later `CLAUDE.md` with text
does not import is the one Codex reads: setup under Claude Code writes its own into that
`CLAUDE.md`, and `--remove` there leaves the `AGENTS.md` one to the Codex plugin's
`$loom-setup --remove`.

Where prompts get no code pointers ([`prompt_pack`](#what-a-prompt-gets) off, or at its
default a checkout whose own repository no lookup has found in an index), and where the
index is still being built or stopped on an error, the block is:

```markdown
<!-- loom:start (managed by Loom setup: edits here are overwritten) -->

## Loom

- Call `loom_code_search` only when your own search misses the code or the task names no file or symbol.
- `loom_code_edit_context` with `names` (`symbol` or `path:symbol`) reads two or more definitions you can name, and their tests, in one call.
- `loom_code_callers` and `loom_code_impact` give a symbol's callers and tests.
- The index holds committed code: check what it returns against the files.

<!-- loom:end -->
```

The block is 60 words and 502 bytes. Claude Code does not pass the two marker comments
to the model; what it does pass is 410 bytes, read by every request of a session.

The block asks for no first call. The first line says when a search of the index is
worth a request: after the agent's own search has missed the code, or for a task that
names no file or symbol to search for. The entry loads no tool schema up front, so a
Loom call costs one tool-search request first
([below](#the-mcp-entry-and-its-header-helper)), and a session told to search the index
ahead of its own lookup pays both requests on every task, also where its own first
command finds the code. The second line names the call that reads several definitions at
once: `loom_code_edit_context` with the names of two or more definitions returns their
bodies and linked tests in one reply, in place of one request that locates them and
another that reads them. It asks for no call for a single definition, which costs the
agent one command of its own. The third line names the tools that answer with a symbol's
callers and the tests linked to it.

The block is the same for the `code` and `both` [modes](#modes) and names code tools
only. Memory needs no line: the hooks put the session primer and the first prompt's
recall into the session, and a line asking for `loom_context_pack` would fetch the same
context again. Besides a checkout whose prompts get pointers, setup writes nothing, and
says why, in three cases:

- **`memory` mode**, which leaves the code index out: its MCP entry lists no code tool.
- **A checkout that a session looked up and found in no index**, where the search has
  nothing to answer. Run setup again after the repository is indexed.
- **An invalid `server_url`**, which selects no mode. The SessionStart hook reports it
  ([install](#install)).

What a run of setup does and leaves alone:

- **Idempotent.** A second run changes nothing. After a plugin update changes the
  wording the same command replaces the block in place; after the `prompt_pack` option
  changes, or the repository's index becomes ready, it writes the block or removes it.
- **Removable.** `/clickhouse-loom:loom-setup --remove` takes the block out and deletes a file it
  leaves empty, which its line then names as deleted.
- **A file it cannot change safely stops it.** Setup names the file, exits with an
  error and leaves the file as it is in four cases: a start marker with no end marker
  after it, or the reverse (a `<!-- loom:start` that is not a whole marker line counts,
  also in your own text); more than one block; bytes that are not UTF-8; a file that
  cannot be read. Delete the stray marker line or the extra block, or save the file as
  UTF-8, and run setup again.
- **Reported when missing, outdated or not needed.** SessionStart says so in one line, once a day for each
  checkout, and `/clickhouse-loom:loom-status` shows an `instructions` warning; both name the
  command. Neither appears in memory mode or in a checkout a lookup found in no index,
  nor where prompts get pointers and the file holds no block. The SessionStart line
  appears only when that session's own lookup found the checkout in an index: not in a
  checkout with no git remote, with `LOOM_CODE_MAP=false`, or when the lookup did not
  answer. `LOOM_SETUP_LINE=off` drops the SessionStart line, for a repository that
  declines the block and for a harness that runs each session in a fresh directory. No
  hook writes to the repository.
- **Repository documents off.** When the session's lookup found that the repository's
  own Markdown files are not Loom documents, setup prints one more line: `loom:` and the
  server's notice, which says what turning them on does and who can, with the
  [`loom docs enable`](../code-index/repositories.md#turning-them-on-from-a-terminal)
  command for an admin of the repository. The skill relays the line as it is; the person
  runs the command in their own terminal, and the plugin never runs it or calls
  `code.repo.set_documents`. `--remove` prints no notice.
- **Scripted setup.** Run `node <plugin root>/bin/loom-setup.mjs` from the repository.
  Setup uses the Claude MCP endpoint's mode or the mode saved by the last session.
  Without either, it uses `LOOM_MODE`.

The block leaves the agent its own tools: it reads working-copy changes locally, and
checks what Loom returns against the files. An instruction guides the agent's choice; it does not prove a lookup
occurred.

### Where prompts get pointers

Where prompts get the code index's pointers ([`prompt_pack`](#what-a-prompt-gets): at
its default in a checkout whose own repository is indexed, or `on`) setup writes no
block, and removes the one it finds as `--remove` does. Where that deletes a `CLAUDE.md`
that held only the block, Claude Code reads the `AGENTS.md` beside it, so a block in
that file goes in the same run. A line that imports `AGENTS.md` stays, also where the
removal deleted that file: it may be your own. Neither setting covers an index that is
still being built or that stopped on an error: searches of it are incomplete, so a
prompt there may get no pointers. The `pointers` line of `/clickhouse-loom:loom-status` warns of
such an index, and setup writes the block there until a lookup finds the index ready.
The prompt hook has searched the
index with the prompt before the agent reads it and put what it found beside the prompt
([what the hooks do](#what-the-hooks-do), `loom-prompt-pack.mjs`). The pointer block of
a search answer says on its first line that its paths and line ranges are candidates to
check and that a search is for a task none of them fits. A block in the instruction file
would say that again on every request of every session, and a file setup created for it
would bring the client's framing of an instruction file with it.

Not every prompt there gets that line. The answer to a named definition, callers or
impact question opens with a line of its own, which names neither the check nor the
search. The hook sends no pointers, for example, for a self-contained request, a
local-only change or a memory question, or where the index does not rate its search
answer low-risk and no pick worded it `high` or `medium`
([Claude does not call Loom tools](#claude-does-not-call-loom-tools) has the rest). On a
server with no embedding model, or in a code namespace an administrator has not
calibrated, that can be every search answer no pick stands behind: the checkout then has
neither search pointers nor the block for those prompts, and the `pointers` line of
`/clickhouse-loom:loom-status` prints the risk its test search read. With
`prompt_context` off the hook sends nothing for any prompt: the session has pointers
only where a pipeline put them in the prompt before it started the agent. For a prompt
without that line no line of the instruction file names the search, and nothing the hook
adds to a prompt names `loom_code_edit_context`. The tool listing names both and the
`loom-code` skill names the search, and the agent rarely acts on those alone.

Setup reads the `prompt_pack` option of the last session that started with the plugin,
since Claude Code gives a skill's shell no install option. Codex and a hand-wired client
have no option: there setup reads `LOOM_PROMPT_PACK`. Under `on` it writes no block.
Under `auto`, the default, it writes none where the hooks' last repository lookup found
the checkout's own repository in an index of the Loom they talk to, which is where its
prompts get pointers, and the block anywhere else; it makes no lookup of its own. Under
`off` it writes the block, and under either other setting where that lookup found an
index that is not ready. Under `on` a block the file holds otherwise counts as one to remove:
the SessionStart line and `/clickhouse-loom:loom-status` say so, and `/clickhouse-loom:loom-setup` takes it
out. Under `auto` both leave a current block alone: the block is in a file of the
repository that a clone of it and a clone of a fork of it share, and the fork's prompts
get no pointers. They still name a block from an older plugin or with edits, and a
`CLAUDE.md` that holds only the block beside an `AGENTS.md` with text of its own. Commit
the file as the checkouts most of the team works in need it. Setup's line names what it
read: the `prompt_pack` setting and, under `auto`, that Loom indexes the checkout's own
repository. Under `on` the choice between writing the block and removing it depends on
the lookup only for an index that is not ready; setup still writes and removes nothing
in a checkout that a lookup of the last ten minutes found in no index.

[`prompt_context`](#what-a-prompt-gets) changes none of this. A session that turns
its prompt context off reads the file the repository holds, hears at SessionStart what
a session with the context on would, and leaves the setting setup reads as the
install's `prompt_pack` has it.

## Claude does not call Loom tools

Count agent tool calls and hook requests separately. In an indexed checkout, unless the
install turns the prompt's code pointers off ([`prompt_pack`](#what-a-prompt-gets)), the
prompt hook searches the code index before Claude chooses a tool and supplies matching
symbols and line ranges, and Claude can use those pointers through a targeted `Read`
with no explicit Loom tool call.
The test gate also calls `code.test_gate` itself, after an edit or a shell command that
may have written a file; it names a changed file's own test, where the file has one,
and does not execute it. Zero explicit calls alone does not establish that Loom was unused.

Check the setup in this order:

1. Where prompts get no code pointers, check that the repository's `CLAUDE.md`, or its
   `AGENTS.md` where it has no `CLAUDE.md`
   or one that imports `AGENTS.md`, holds [the instruction block](#the-instruction-block);
   `/clickhouse-loom:loom-setup` writes it. Without it the agent rarely calls a Loom code tool. With
   it the agent calls `loom_code_search` when its own search misses the code or the task
   names no file or symbol.
   Where prompts get the index's pointers there is no block, and the agent
   searches only for a task the prompt's pointers do not cover. The block
   names `loom_code_edit_context` for reading two or more definitions in one call.
2. Run `claude plugin list` and check that `clickhouse-loom@loom` is enabled. The plugin and server
   have separate versions; updating the server does not update the plugin.
3. Open `/mcp` in Claude Code. Check that Loom is connected and lists
   `loom_code_symbol`, `loom_code_callers` and `loom_code_search`. A connected server
   without these tools cannot serve Claude's code lookups. Use `toolset=coding` and a
   [mode](#modes) that includes code in `server_url`. `toolset=all` omits code tools
   when the server's `LOOM_MCP_CODE_TOOLS` is false; it is not a substitute for
   `coding`.
4. Run `/clickhouse-loom:loom-status` for runtime, server, token and namespace checks. Never share
   tokens or authorization headers in a support report.
5. Check the SessionStart output for the matched repository and code namespace. A new
   session whose MCP connection carries the checkout is told neither, so an output
   without them there is the working state; otherwise a line says why no index is read (a repository
   this Loom does not index, one you are not a reader of, a token that does not name its
   namespace, an index still being built). Compare
   the indexed commit from `code.index_status` with the checkout's `git rev-parse HEAD`.
   A missing remote, an unindexed repository or a failed lookup needs attention before
   measuring retrieval. See [adding repositories](../code-index/repositories.md).
6. Check `/hooks` for the plugin's SessionStart and UserPromptSubmit handlers. A harness
   using `--bare`, `--safe-mode` or disabled hooks does not run the normal plugin path.
7. Inspect failed tool results as well as attempted calls. In headless `dontAsk` mode,
   an unapproved tool is denied. When managed settings set
   `allowManagedPermissionRulesOnly`, a command-line `--allowedTools` list cannot grant
   access. Have the policy owner approve the intended Loom tools; do not rename the
   registration or disable the policy to evade the denial.

When a headless harness restricts `--tools`, include `ToolSearch` to preserve deferred
MCP tool loading. Omitting it loads the MCP schemas into context up front; it does not
show whether the task needed those tools. `--allowedTools` controls permission and
cannot restore a tool omitted from `--tools`. See [Claude Code tool search](https://code.claude.com/docs/en/mcp#configure-tool-search).

In the `coding` toolset the server requests upfront loading for
`loom_code_edit_context` and `loom_code_grep`, and for `loom_code_symbol`
outside the compact shapes (`schema_profile=compact` or `plugin`). Clients can discover the other code tools
and, where listed, general search (`loom_search`) and the dispatcher (`loom_op`)
when needed.
Other toolsets, a union such as `coding+tracker` included, request upfront
loading for `loom_code_search`, `loom_code_grep`, `loom_code_symbol`,
`loom_search` and `loom_op` where listed. The published plugin's entry names
`schema_profile=plugin` on the `coding` toolset: the toolset in the compact
shapes, without the tools the hooks and the startup instructions make redundant ([modes](#modes)). Without the header below, the server loads three code tools
up front on that profile: those two and `loom_code_search`. In [code mode](#modes)
the entry lists the code tools alone; in memory mode it lists no code tool and
loads none up front.

Nothing tells every session to call a Loom tool:
[the instruction block](#the-instruction-block) names the search for code the agent's
own search misses and for a task that names no file or symbol, and the pre-edit
read for two or more definitions the agent can name; where the prompt hook
brings the index's pointers with the prompt there is no block, and a search answer's
pointers ask for a search only when none of them fits. Every request of a session
re-reads each schema loaded up front, called or not, so the entry's header helper asks
the server to load none up front (`X-Loom-Tool-Loading: on-demand`). Every tool stays listed
for tool search, a Loom call costs one tool-search request first, and
the startup instructions say nothing about the code tools (in code mode there are none).
In an indexed checkout whose connection carries it, the plugin's text in the first
request in code mode is about 1,050 bytes before a prompt's pointers: the three skill
descriptions and the tool names.
With `prompt_pack` off, or in a checkout no index holds, no pointers are added
to that request, and where setup wrote the block it is 410 bytes more. The
three schemas would be about 4,000 bytes more. A server that does not read the
header keeps its own loading and its own startup instructions.

`LOOM_MCP_ALWAYS_LOAD_TOOLS=auto` selects the defaults above. Supply a comma-separated
list of operations such as `code.symbol` or synthetic tool names such as `loom_op`
to select a different set. An empty value leaves loading to the host. The model
chooses calls and the server enforces permission in every mode.

MCP connections receive routing for the available Loom capabilities, including
memory, documents, code, issues, tasks and records. Prefer a fitting listed tool;
use `loom_op` help to discover an unlisted operation. The assistant toolset has
only its listed read tools. This guidance does not depend on plugin hooks.
The plugin's own connection gets one
paragraph instead, because its hooks say the rest when it applies: the
checkout's code namespace at session start, the Loom call in place of a local
read they refuse, a file's memories at its first local read or before an edit
and recalled memories beside the prompt. In a one-plane [mode](#modes) the paragraph is that plane's sentence.
A first-step memory pack requires a default memory namespace; code tools use
the supplied code scope. Instructions guide tool choice and do not prove a
lookup occurred.

Loom returns the complete MCP initialization instructions without a character cap.
The client can apply its own limits. In Claude Code,
[`CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH`](https://code.claude.com/docs/en/mcp#change-the-description-length-limits)
controls the client limit for server instructions and tool descriptions.

The plugin's `loom-mentor` skill can load automatically when the relevant Loom
operation is unclear. It covers capabilities beyond code and memory and defers
to a fitting tool the agent already knows. Existing context can satisfy a task;
tool routing does not require extra lookups or authorize writes.

Managed settings can also set hook environment variables. Clearing the launcher's
environment does not clear those settings; inspect the effective configuration and
respect its policy. See [settings precedence](https://code.claude.com/docs/en/settings#settings-precedence).

`LOOM_CODE_SHUNT=off` disables code-read substitution. Automatic code pointers on
prompts are sent in an indexed checkout unless `prompt_pack` or `LOOM_PROMPT_PACK=off`
turns them off. Prompt-time
memory recall has its own `LOOM_PROMPT_RECALL` control, and `LOOM_PROMPT_CONTEXT=off`
turns both off ([what a prompt gets](#what-a-prompt-gets)). Record these choices in
comparisons; enabling the code hooks alone does not establish a benchmark improvement.

Where it is on, the prompt pack selects one bounded lookup for a clear named definition, callers or
impact question, and uses search for concepts. Named implementation or behavior
questions can receive the definition body within the existing 600-token server budget;
pure location and signature questions receive pointers. Large definitions remain
elided and need a focused read. Returned bodies are delimited as untrusted data.
It skips explicit memory questions,
local-only changes, self-contained requests and a turn the host writes itself when a
background command ends (one that opens with `<task-notification>`). Ambiguous or empty typed answers do
not trigger another automatic lookup. Search pointers are sent only when
the index labels its own answer low-risk (or, with `LOOM_PROMPT_PACK_MIN_CONF`
set, from that confidence) and never when it abstains. An answer the server's pick
worded `high` or `medium` is not held to the label: with the variable unset it sends its
first pick alone where the label is not low
([model-picked pointers](#model-picked-pointers-for-a-bug-report)). Under either gate each unit of
the answer is held to the place test on its own, and only the units that pass, the
answer's places to edit, are sent, one pointer per place, because the model re-reads the
pointers on every later request: a unit that is not a place is not carried by one that
is, and an answer with no place sends nothing. In Python, C and C++, TypeScript and
JavaScript, Go, Rust and Java source a unit is a place when it is a definition (a
function or method, a class, a named symbol); the file's leading comments and imports
and its module-level code are not, and neither is any unit of a source file the index
could not parse. In C#, PHP, Kotlin, Swift and Scala source every unit is a place but
the file's leading comments and imports: their parsers cut a class into its methods, and
the lines between them (the class's head, fields, constants and properties) are units of
their own, as top-level code is. A file of theirs the index still holds as text (indexed
by a server without those parsers, or before them and not re-read with
`loom code backfill --languages`) is line windows, and each window is a place. A unit of
any other file is a place: a notebook, a component file, SQL, shell, configuration, and
source in a language neither rule names (Ruby, Lua).
A document is a place when the request asks for documentation or the prompt names the
file: `.md`, `.mdx`, `.markdown`, `.rst`, `.adoc`, a change log, release notes or a
README by its name (`CHANGES`, `HISTORY` and `NEWS` as written, `changelog`,
`release notes` and `readme` in any letter case), and a `.txt` file of a `doc`, `docs`
or `documentation` directory that is not a requirements, constraints or CMake file. A
unit of another file a fix is not made in is a place only when the prompt names the
file: a Python migration file named by its number under `migrations`, a C or C++ file
in a directory below a directory named `external`, at any depth
(`lib/external/zlib/inflate.h`), and at the top of the repository the `extern` and
`release` directories, their documents too, and `setup.py`, `fabfile.py`, `noxfile.py`
and `pyproject.toml`. Any other file under an `external` directory is source. A
migration written by hand in SQL or another language is source. A file is
named, spelled as its path spells it, by the path or a tail of two
or more of its segments under any directory, by its base name after `./`, or by a bare
base name that has an extension and no directory before it: `CHANGES` as a word names no
file. A mention anywhere in the prompt counts, also in a sentence that tells the agent
what not to edit and in a pasted traceback: the hook does not read which way a mention
points. Naming a
file lifts the rule on its path, not the rule on definitions. A test counts when the
request asks for tests or the prompt names the test's file. For a request that asks for tests
module-level code, and a unit of a source file the index could not parse, count too: a
pytest fixture in `conftest.py` and a CI definition written as assignments are
module-level code outside any test directory. The same units, among them the lines of a
class outside its methods (the index chunks them as it chunks module-level code), count
as the first result of a [picked answer](#model-picked-pointers-for-a-bug-report). The
pick model's candidates hold such units, and it read the request against them before it
put that one first; a fix can be made outside any definition, in a setting or a class
attribute. A result below the first counts as in an answer with no pick, a definition
always and such a unit only for a request that asks for tests: the reply marks none of
them as a pick. The hook reads whether a request asks for
tests as the search ranking does: from every search term (a word or a part of an
identifier) of a request of at most 48 terms, and from the first 16 of a longer one, so
an issue that names a test where the fault showed does not ask for tests. Whether a
request asks for documentation is read from the same terms: one of `doc`, `docs`,
`documentation`, `documented`, `readme`, `changelog`, `release`, `releases`, `guide`,
`tutorial` and `manual`, the words for which the search ranking lifts its penalty on
documents. A request to change a page that holds none of them gets no pointer to a
document it does not name. A test is a
file under a `test`, `tests`, `__tests__`, `spec`, `specs`, `test-data`, `testdata` or `test_data` directory or with a test-style name, so source a framework keeps in a directory named
`test` and design documents in a directory named `specs` count only for such a request
or by name.
No pointer's range lies inside another's. A range and the ranges the answer holds inside
it (a class and its own methods) are one place: each innermost definition the prompt
names stays (the last segment of its name, four characters or more, as a whole word),
else the range when the prompt names it, else the one the index ranked first. What is
chosen so, when it is a range of more than 200 lines, gives way to the first-ranked
definition the answer holds inside it, which is the part of it the search matched, so a
long class the prompt names is sent as that method; with none inside it, it is sent as
its first line, the definition's signature, with its length
(`path:643 Permutation (372 lines)`). The highest-ranked place in the file of the answer's
first result is listed first, also when that result is no place itself or is sent as a
definition ranked below another file's; the other places keep the index's order, as all
do when that file has no place. The low-risk label says the index holds code about
the prompt, not that the pointers are where a fix is made, and no field of the answer
tells the two apart. The place test reads a unit's path and kind and does not tell them
apart either: an answer that holds only other places is sent.
The pointers are candidates, and
the text does not tell the model to stop searching. The prompt waits for the lookup
no longer than `LOOM_PROMPT_PACK_TIMEOUT_MS` (2.5 s), which the repository lookup and
the answer share: pointers that have not arrived by then are skipped. A searched prompt
that reads as a bug report has `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS` (6 s) instead, whatever
the first variable says, and a repository lookup that is not cached can end up to
1.5 s past either bound on a slow server
([the pick](#model-picked-pointers-for-a-bug-report)). A search with no semantic leg
(a server with no embedding model, or a vector leg that failed or missed its deadline)
reads `medium` (confidence 0.5), so it sends no search pointer but the first pick of an
answer the pick worded `high` or `medium`. `LOOM_PROMPT_PACK_MIN_CONF=0.5` sends search pointers for
every indexed-code answer whose confidence is 0.5 or more, such a search's included, but not
for one the pick worded `low`. A code namespace an
administrator has not calibrated can read answerable prompts `medium` or `high` risk,
and with the variable unset then sends only the first pick of an answer the pick worded
`high` or `medium`
([`code.calibrate`](../../operations/code-index-operations.md#first-index)). Supply a task inside `<issue>...</issue>` when a harness adds instructions;
the existing query helper extracts that block. It also reads a prompt that opens as labelled
lines (`repo: ...`, `base_commit: ...`, `problem_statement: ...`): one to twelve labelled lines
whose value is one word, then a line labelled `issue`, `task`, `problem`, `question`, `request`
or `query` (or one of these with `statement`, `description`, `text` or `body`). The search text
is that line's value, to the end of the prompt, without the sentences that tell the agent how
to work or answer; a value shorter than 12 characters leaves the whole prompt as the search
text. A YAML block marker after the label (`|`, `>-`) and quotes around the whole value are
not part of the value. The lines above it are left out whatever they hold (`file: src/a.py`,
or `task: T-123` above a `problem_statement:` line). One line may stand above the labelled
lines and is left out too: a lead-in that has no label of its own and ends in a file path and
a colon (`Fix the issue described in ../task.yaml:`). The file path is the line's last word.
A word that opens with `//` or has a colon before its first slash is not one: a URL with a
scheme (`https://example.org/api.json:`) or a remote (`git@example.org:team/app.git:`), but
not a drive letter (`C:/work/task.yaml:`). A URL with no scheme (`example.org/api.json:`)
reads as a file path. A prompt with any other first line (a question that ends in a colon,
in such a word or in a dotted name with no path, such as `Node.js:` or `ci.yml:`, a labelled
line of prose), with a labelled line of prose above the request, or with the labelled lines
further down, is searched as written.

A request that holds three or more Markdown heading lines (`#` to `######`, then text)
outside fenced blocks is a filled-in form. The search text leaves out those lines and the
`_No response_` lines of empty fields: a repository keeps the same headings in its issue
template and in the code that writes a report for one, and the search ranks those first.
What is left is searched when it has 12 characters and more than one word; otherwise the
request is searched as written. The request the plugin sends with its lines keeps its
headings.

Memory recall's default `first` mode makes one attempt on the first qualifying prompt,
even if the answer is empty or abstains. A clear named definition, caller or impact
question skips default recall and leaves that attempt available. Mixed requests for
saved memory, decisions, conventions or lessons still qualify, as do conceptual tasks.
Use `on` when recall on each qualifying prompt, including named code questions, is wanted.
Whether a prompt qualifies, names a definition or asks for saved memory is read from the same
text as the code pointers' search: the inside of an `<issue>` block, or the request line's
value of a prompt that opens as labelled lines. A request there that opens `Use only the
provided source` gets neither recall nor pointers, and one that opens `Remember ...`
qualifies for recall and gets no pointers. A turn the host writes itself when a background
command ends qualifies for neither. The memory search itself is sent the whole prompt; on a
prompt that asks for past-session turns, it is sent the request text the code search reads,
without the cue phrases.

A prompt that asks about past sessions also gets the turns of past sessions that hold its
words. It asks with a history cue: "why did we", "what did we decide about", "last time",
"in a previous session" or "have we tried" and their kin; "why did I get this error" asks
about the present and is no cue, nor is "the last time" in "store the last time the user
logged in". Such a prompt, the first included, asks for the turns on
at most three prompts a session, searched without the cue's own words. They come only when
a turn holds one of the prompt's rarer words, and follow the memories inside the same
block: whole lines within the same 1,600 characters, none the session has already seen.
Under `first` a later prompt with a cue asks for the turns alone; under `on` a cue past the
third gets its memories only. A prompt without a cue never asks for past turns. With
recording off, the turns memory extraction kept are still searched, and the primer's
recording line says so: `# Loom: full transcripts are not recorded for <namespace>; turns
kept for memories are still searched.`

A recalled memory that is linked to a file of the checkout is added whole at the prompt
only when the prompt names that file or definition, or asks for saved memory. A prompt
names it by the path, the file name, or the last segment of the definition's name when
that has four characters or more, in any letter case and not inside a longer identifier.
Otherwise the prompt gets one line for the record, its key and the file, and the session
counts the record as shown: `loom_memory_get` reads it whole by that key, and
`loom_search` finds it.

The file-context hook adds the record's own line after a local read of that file and
before an edit of it: 220 characters at most under its key, among the file's other
records in a block of 300 tokens. A record the prompt got whole is not printed again at
its file, unless it is a decision or a constraint. What that hook does not cover:

- a read that [the code shunt](#the-code-shunt) denies and answers from the index adds
  no line, and neither does a read through a Loom code tool, whose answer can carry the
  record as a linked lesson instead;
- the hook looks up 40 files a session at most, and stops after three lookups the server
  did not answer;
- a subagent's read puts the line in the subagent's context.

A record is shortened to that one line only in a checkout of a repository this Loom
indexes, when the record is in the session's namespace or the repository's code
namespace, is linked to code of that repository, and has six linked places at most. In
a checkout with no remote, with `LOOM_FILE_CONTEXT=off`, and for a record no longer than
the line, the prompt gets the record whole. Decisions and procedures are always added
whole.

The plugin's startup instructions name no tool to call first, and its `loom-code`
skill can load automatically. The agent follows the repository's own instruction file
more reliably than either: where prompts get no code pointers,
[the instruction block](#the-instruction-block) is the project's policy on when to
search the index, and `/clickhouse-loom:loom-setup` writes it.

A saved fact and an established code reference are separate outcomes. Check the
returned metadata before claiming a link or change tracking; a file path in prose
alone does not confirm either. Required recall and validation belong to the
application's orchestration; instructions guide the model's choices.

For headless Claude Code, keep the `project` setting source enabled: passing
`--setting-sources ''` excludes the project's `CLAUDE.md` as well as its settings.

When reporting a comparison, include the plugin and server versions, model, repository
and indexed commits, listed code tools, hook output, explicit tool calls, failed requests,
cost and elapsed time. Keep the task and test budgets equal between arms. To isolate
the test gate's contribution, compare a baseline, the plugin with `LOOM_TEST_GATE=off`,
and the full plugin. Index the issue's starting commit so the real fix is not searchable.

### Who owns the calls and validation

| Path                             | Who chooses the operation                       | Evidence to check                                          |
| -------------------------------- | ----------------------------------------------- | ---------------------------------------------------------- |
| SDK or HTTP stages               | Application code invokes the stage directly.    | A valid scoped result and the controller's validation.     |
| Plugin hooks                     | Configured handlers run on matching CLI events. | Hook event, server request, returned context and delivery. |
| Model tools backed by SDK or MCP | The model decides whether to investigate.       | The actual call and a valid result, not a listed tool.     |

Exposing an SDK binding does not force the model to use it. Zero model-selected MCP
calls can still include automatic hook requests. A request attempt alone does not
prove success or useful context. Required retrieval or validation belongs to a
controller that runs the stage and rejects missing or invalid results; a tool listing
or a prompt instruction does not enforce the gate. See [agent integration](../../guides/agent-integration.md).

Normal `claude -p` runs can discover project settings, plugins and hooks. `--bare`
skips discovery: explicit MCP configuration or plugin flags can still load tools,
but hooks do not run, even when explicitly configured. Calling a model API directly
runs only the client program, without CLI hooks. See [headless usage](https://code.claude.com/docs/en/headless).

### Hook context does not appear

The file-context hook runs on `PostToolUse`, after `Read`, `Grep` and `Bash`, and on
`PreToolUse`, before `Edit`, `Write`, `MultiEdit` and `NotebookEdit`. After a read it looks
up each file of the checkout the call read: the file `Read` names, a `Grep` of one file,
and in a shell command a file read whole or by a line range (`cat`, `sed -n`, `head`,
`tail`) or searched by name (`grep pattern file`). A command the hook cannot follow, such
as a script that opens the file, starts no lookup. The hook emits context only when
`memory.for_file` renders matching memories, decisions or constraints. When the checkout
has a remote, your own rows are asked for by repository and not by the `project:` tag: by
the `repo:<id>` tag of each of its remotes and of the repository its index matched. A row
written in another repository is then not shown, even when both checkouts have the same
folder name or the same `LOOM_PROJECT_NAME`, nor is a row that carries the `project:` tag
alone; a worktree under another folder name gets the repository's rows. A checkout with no
remote asks by the `project:` tag. On a deployment whose default scope is `all_mine`
(`LOOM_MEMORY_SEARCH_DEFAULT_NAMESPACE_SCOPE`), the lookup of a checkout with a remote
also returns the rows you wrote in your other namespaces, the ones prompt recall reads; a
row from one names its namespace. Every lookup also asks for the file rules of the
memory namespaces you
[took up](../namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces)
(`include_taken_up` on `memory.for_file`): each prints on one line that names its
namespace and author, `- Team rule (namespace "team-pay", by lee, 3 days ago) …`, and the
guidance after the block says to remove a wrong one in the namespace its line names. A
server that does not know the flag answers as it does without it. A file is looked up
once per session and agent context, including an empty answer; a compaction clears that,
and before an edit a file shown more than `LOOM_FILE_CONTEXT_TTL_MIN` minutes ago is
looked up again. A record is printed once per session and agent context as well: one the
prompt gave whole, or one printed with the same line in another file's block, is left out
of a later block, and a block with nothing else to print is not added. A record's line
says the state of its code in that file, so a record whose code changed in a second file
is printed there. A team rule, a decision and a constraint are printed under every file
they name: the block's first line is what says the rule holds for that file. A compaction
clears what was printed, and before an edit a record printed more than
`LOOM_FILE_CONTEXT_TTL_MIN` minutes ago is printed again. Leaving a record out needs a
server that names the rows a block prints (`printed` on `memory.for_file`); a block from
one that does not is added whole. An empty answer does not count while the checkout's
last repository
lookup is one the server did not answer: a fork whose parent only the server names is
then asked for by its own id alone, so the file is looked up again at its next read or
edit. Reads look up at most three files per call and 40 per session, and stop
after three lookups the server did not answer.

Every lookup of a file in the checkout also asks for the document sections that cover it
(`include_documents` on `memory.for_file`) and names the client in `X-Loom-Client`, so a
section of a file Claude Code loads by itself (`CLAUDE.md`, `.claude/rules/`) is not
offered. An edit of a file outside the checkout asks for its memory alone: it is looked up
by its bare name, which the documents would read as the repository root's file. The
sections print after your rows, in the same block, as the server words them: the
nearest sections, one section's text or where to read it, and the note on each section's
marks. A section is printed once per session and agent context, and again when its text or
that note changed; a compaction clears that. Before an edit the hook prints, with no request and
from the file's last answer, at most three lines naming the sections that describe the
file's symbols: first those of the symbols the edit names, then those whose lines it
changes, then the others, and a line naming the sections left out. Once a session has
printed `LOOM_FILE_CONTEXT_DOC_SESSION_TOKENS` document tokens, a section prints its
location alone and only the short edit lines of the symbols an edit names or changes
print. When a repository's Markdown files are not documents and your checkout tracks
Markdown Claude Code does not load by itself, you see the server's notice on how to turn
them on once per repository on this machine, as a message from the hook that the model
does not see. `LOOM_FILE_CONTEXT_DOCS=off` turns all of this off.

A section of your checkout's own repository is compared with your copy of its file
before it prints ([checking a section against your checkout](../living-documents.md#checking-a-section-against-your-checkout)).
When the copy matches trunk's text, or the hook does not read the file, the section prints
as served. When it differs, the hook prints no trunk text: a marked section gets one line
saying that your branch changes it, that your copy still names the symbol the mark says is
gone, or that your checkout predates the change, unless git did not answer in time. A
comparison runs at most four local git calls, each given up after 1 s.

The blast-radius hook runs on `PostToolUse` after `Edit`, `Write` and `MultiEdit`.
It stays quiet for untracked files, empty diffs, repeated impact results, an unavailable
index or a failed request. Edits performed through `Bash`, including scripts using
`python` or `sed`, do not match either edit hook.

The test gate's line does follow a shell edit. It runs on `PostToolUse` after `Bash` and
`PowerShell`, and rides the blast-radius hook after `Edit`, `Write` and `MultiEdit`. It
emits `Loom test for <file>: <command>` the first time the
session changes a file, and only when the command names the file's path, the file
differs from `HEAD`, it was written after the session began, and the file has a test of
its own with a runner the checkout configures ([the test gate](#the-test-gate)). It
stays quiet for a file with no such test, one whose test an earlier line named or the
command itself ran, a comment-only change, an untracked file, a file already asked about in the session, an
unavailable index or a request that failed twice, and always with `LOOM_TEST_GATE=block`
or `off`. A command that only reads (`grep`, `cat`, `sed -n`, `git diff` and the like,
with nothing redirected to a file) wrote no file: it gets no line, starts no git
process and sends no request.

Headless sessions support `hookSpecificOutput.additionalContext`; ordinary visible
assistant output does not prove whether that context reached the model. Capture
`--debug hooks,mcp` output privately and redact tokens and authorization headers before
sharing it. Include the hook event, tool name, hook output and relevant stream events.
Correlate them with server requests to `memory.for_file`, `code.impact` and
`code.test_gate` to distinguish
hook matching, request execution, nonempty context and delivery to the agent.

## Configuration

**Where the hooks find the server and the identity.** The MCP endpoint selects the
control-plane base, including its proxy prefix. Credentials and identity follow the
lookups below (`lib/loom-client.mjs`):

| What      | Lookup order                                                                                                                                    |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| server    | the base of `server_url`; its default uses `LOOM_BASE_URL`, else `http://localhost:7777`                                                        |
| token     | `LOOM_API_KEY` → `token` option → the file `LOOM_API_KEY_FILE` names → `config.json` `token` → `~/.loom/token` (with `LOOM_API_KEY_FILE` unset) |
| org       | `LOOM_ORG` → `config.json` `org` → the token's `org` claim → `default`                                                                          |
| namespace | `LOOM_NAMESPACE` → `config.json` `namespace` → the token's first non-wildcard namespace → `coding`                                              |
| agent     | `LOOM_AGENT` → `config.json` `agent` → `claude-code`                                                                                            |

Store the remote server's token in one file for the hooks, helper and CLI
(`LOOM_CONFIG_FILE` moves it):

```json
{ "url": "https://loom.example.com", "token": "<writer JWT>", "namespace": "my-team" }
```

The MCP entry does not read it: its URL is the `server_url` install option, whose
default appends `/mcp?toolset=coding&schema_profile=plugin` to `LOOM_BASE_URL`, else
localhost. Set the endpoint too; a config file alone does not select the plugin's
destination.

**Project scoping.** The project is the basename of the git toplevel
(`LOOM_PROJECT_NAME` overrides it). With the default `LOOM_PROJECT_SCOPE=tag`, every
project writes to one namespace and each row carries a `project:<name>` tag.
`LOOM_PROJECT_SCOPE=namespace` makes the project name the namespace instead. Rows also
carry `repo:<id>`, a hash of a remote's normalised URL: the remote the checkout's index
matched, else `upstream`, else `origin`, else the first remote (`LOOM_REPO_REMOTE`
overrides the remote), and the file-context hook asks by the checkout's `repo:` tags (the
override's alone when it is set) and not by the project tag, so two clones of different
repositories with the same directory name, or with one `LOOM_PROJECT_NAME`, do not share
file memory.

## Modes

With `schema_profile=plugin`, the endpoint's `mode` query parameter selects which planes
the hooks use. It also narrows the MCP listing when the toolset includes `coding`. For a
code-only session:

```bash
claude plugin install clickhouse-loom@loom \
  --config "server_url=https://loom.example.com/mcp?toolset=coding&schema_profile=plugin&mode=code"
```

| Mode             | The hooks                                                                             | The MCP entry lists                                                  |
| ---------------- | ------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `both` (default) | capture the session, recall memory and answer from the code index                     | 20 tools: the `coding` toolset without four of its tools             |
| `memory`         | capture the session and recall memory; no request reaches the code index              | 7 tools: the listing without its code tools, and the duplicate check |
| `code`           | answer from the code index; nothing of the session is captured, recalled or extracted | 14 tools: the code tools alone                                       |

- **Code mode** captures nothing: no tool observation, chat turn, brief, working-memory
  note or session hand-off. The server has no session to extract facts from, so it makes
  no model call for one. The hooks read no memory either: no primer pack, no recall and
  no file memories. The code shunt, the prompt's code pointers, the blast radius and the
  test gate work as in `both`; the shunt's `gh` issue-search redirect and the mentor
  hints, which each name the other plane's tools, are off.
- **Memory mode** sends no `code.*` request and lists no `loom_code_*` tool: no redirect
  of a read or grep, no code pointers, no blast radius, no test gate, and no
  `X-Loom-Code-Scope` header; the header helper names only the checkout's repository
  (`X-Loom-Repo`). The file lookup covers your own namespace. A
  repository's team rules are found through its code index, so they need `both`.
- **Every mode keeps the run ledger**: `run.begin` with the first prompt, `run.complete`
  with the last reply, and `cost.record_turns` with the token usage.
  `LOOM_RUN_LEDGER=off` and `LOOM_USAGE=off` turn them off. SessionStart also probes
  `GET /v1/health` in every mode, for the hooks' request bound.
- **An event starts one hook process in every mode.** At a prompt, after a tool call, at
  Stop, at SessionEnd and before a compaction that process is the launcher (`hooks/loom-record.mjs`),
  which loads a script the session waits for only where the mode runs its plane. In code
  mode a shell command starts no hook before it, unless it runs a program the shunt
  judges ([the code shunt](#the-code-shunt)), and the launcher
  after it, which runs the test line, only for a command that may have written a file,
  and the test report, only for one that starts a test runner or shows a pytest refusing the report's option; an edit runs the blast radius; a Stop runs the test gate where the install
  asks for it (`stop_test_gate`). After a
  call that has only memory's scripts to wait for the launcher loads none of them. The
  recording scripts are loaded in every mode, and each checks its plane itself: one whose
  plane is off sends no request and prints nothing.
- **The entry leaves out the tools of the `coding` toolset whose op a hook runs in that
  mode.** In `both` and `memory`: `loom_context_pack` (SessionStart and the prompt hook
  load the pack) and `loom_working_memory_set` (a hook writes the session's note). In
  `both` alone: `loom_tracker_duplicate_check` (the issue-search redirect asks the tracker
  record; it needs the code plane, so memory mode keeps the tool). Each op still runs
  through `loom_op`, for example `{"op": "context.pack", "arguments": {"query": "<task>"}}`.
  The entry also leaves out `loom_activate`, which returns the Loom-first rules and the
  authored profile: the entry's startup instructions carry the profile and one paragraph
  in place of the rules. A client that connects without the plugin's profile lists all
  four. The listing follows the entry's URL, not the session's hooks: where a hook is
  switched off (`LOOM_INJECT_CONTEXT=false`, `LOOM_PROMPT_RECALL=off`,
  `LOOM_WORKING_MEMORY=off`, `LOOM_TRACKER_SHUNT=off`, `LOOM_CODE_SHUNT=off`), and for
  the redirect in a checkout that is not indexed or under `claude --bare`, no hook runs
  the op and `loom_op` is the way to it.
- **No mode declares the `resources` capability**: the `loom://primer` resource holds
  what `loom_activate` returns, which the startup instructions make redundant in the
  same way, so the entry lists no resource. `both` and `memory`
  declare `tools` and `prompts`. Code mode lists no prompt either and declares `tools`
  alone: Claude Code 2.1.332, connected to a server that declares `tools` alone and to
  no server that declares resources, asks for neither list and leaves the names of its
  three resource tools out of the session's requests.
- **The three skills are listed in every mode**: a skill's description is fixed text the
  client loads at start. Each says when to load its skill in one line of at most 160
  bytes, 480 for the three.
- **The listing needs a server that reads `?mode=`** ([MCP reference](../../reference/mcp.md)).
  An older server ignores it and lists both planes; the hooks follow the mode either way.

Omit `mode` to use both planes. A toolset without a `coding` part keeps its MCP listing
even when the hooks use one plane. The Claude Code plugin follows its endpoint, not
`LOOM_MODE`; where `LOOM_MODE` names another mode, the session's primer says so. Codex
and hand-wired clients use `LOOM_MODE` for their hooks; it does not change their MCP
listings.

## The MCP entry and its header helper

The plugin's `.mcp.json` uses the complete `server_url` value. The header helper runs in
the plugin root, so it reads checkout context from SessionStart's private state rather
than its working directory. It sends:

- `Authorization: Bearer <token>`, from `config.json` `token`, then `~/.loom/token`: of
  the hooks' lookup, Claude Code keeps `LOOM_API_KEY`, `LOOM_API_KEY_FILE` and the install
  option from the helper (see above). Claude Code connects the MCP entry while the
  SessionStart hook is still running, so with no token the helper waits up to 5 s
  (`LOOM_MCP_HOOK_WAIT_MS`) for that hook to save one, then performs the same
  first-session sign-up.
- `X-Loom-Code-Scope: <org>/<namespace>`, the code namespace the project's checkout
  resolves to. The server applies it to every `code.*` call that names no namespace, so
  the model does not have to pass one. `LOOM_MCP_CODE_SCOPE=off` disables it, and an
  entry in memory mode sends none and looks no repository up.
- `X-Loom-Tool-Loading: on-demand` for a `schema_profile=plugin` endpoint outside memory
  mode. The server then marks no tool schema to load up front. This header does not
  depend on checkout context or the presence of a Loom instruction block.
- `X-Loom-Client: claude-code` on every connection (`codex` for Codex's fixed entry): the
  server records the client on each code call.
- `X-Loom-Conversation-Id: <session id>`, the session SessionStart published for the
  project, unless `LOOM_SHUNT_REPORT=off`: the server ties the session's code calls to
  the code hook's events of the same session.
- `X-Loom-Run-Id: cc-<session id>`, the run the hooks open for that session, whatever
  `LOOM_SHUNT_REPORT` says. Over MCP the server reads this header only on an assistant
  connection, so on the plugin's connection it labels no call. Codex's fixed entry sends
  none; its SessionStart tells the agent the run's id.
- `X-Loom-Repo: repo:<id>` outside code mode, also with `LOOM_MCP_CODE_SCOPE=off`: the
  repository of the project's checkout (the same `repo:<id>` tag the hooks put on
  captures). The server leaves out of the agent's memory searches and context packs the
  memories that the repository's instruction file already carries for the client, as it
  does for the primer's pack, the prompt recall and the file lookup, whose requests carry
  the same `X-Loom-Repo` and `X-Loom-Client` headers. Code mode lists no memory tool and
  sends no `X-Loom-Repo`. Codex's fixed entry names the repository of its working
  directory. A server that does not read these headers ignores them.

The MCP header helper uses the latest SessionStart checkout directory, held with the
session identifier, client PID, parent PID, process name and OS process creation marker
in a private temporary file. This file contains no token and survives session end. It is
keyed to the client process's creation identity. The helper checks only its own live
process ancestors and waits for a bounded interval. An unavailable process identity,
missing context, unindexed checkout or failed repository lookup leaves the connection
without an implicit code scope; pass org and namespace explicitly in that case. A helper
error does not prevent Claude Code from attempting an MCP connection. A later Claude
Code SessionStart removes the file once its client has exited ([Data
handling](#data-handling)).

The checkout's repository is found from its remotes (`origin`, then `upstream`, then the
rest) through `code.repos`. The plugin names a remote on github.com as
`github.com/<owner>/<name>` and any other by owner and name alone. The server looks the
names up among the repositories it indexes. When none has an index you can read, it asks
GitHub whether a remote named on github.com is a fork, so a GitHub fork with no index of
its own resolves to its parent's index when you can read that one;
`LOOM_CODE_FORK_UPSTREAM_LOOKUP_ENABLED=false` on the server stops that request. The
server names a remote on any other host to no outside service, so a fork there gets its
parent's index through an `upstream` remote that names the parent, or through
`LOOM_CODE_REPO`. So does a GitHub fork whose remote does not spell the host, such as an
SSH host alias (`git@github-work:<owner>/<name>`). An older server asks GitHub about the
first three remotes whatever their host. A plugin older than 1.2.126 names every remote by
owner and name alone, so with this server a GitHub fork with no `upstream` remote reads
as not indexed until the plugin is updated.

`LOOM_CODE_REPO=<owner>/<name>` or a bare name (or the `code_repo` option, or
`code_repo` in `~/.loom/config.json`) is the fallback candidate after the remotes: it
serves a session outside any git checkout, or a checkout with no index, and gives it
that repository's index and scope header. Name the indexed repository there: the server
does not ask GitHub about a fork named as `<owner>/<name>`, which reads as not indexed,
and resolves one named by its URL (`https://github.com/<owner>/<name>`) to its parent's
index, as it does a remote. The helper's repository lookup is bounded at 2.5 s, after
its wait of up to 1.5 s (`LOOM_MCP_CONTEXT_WAIT_MS`) for the session context. A miss
leaves the scope header absent.

See [code index overview](../code-index/overview.md) and the
[MCP reference](../../reference/mcp.md) for how the server uses the scope.

## What the hooks do

The wiring is `hooks/hooks.json`; `hooks/HOOKS.md` has per-hook notes.

| Event                                                                                                                                    | Script                      | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Off switch                                                                                                                                                                 |
| ---------------------------------------------------------------------------------------------------------------------------------------- | --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SessionStart                                                                                                                             | `loom-session-start.mjs`    | one budgeted `context.pack` primer (the guide and pinned rows of the other namespaces the user has taken up, on top of the budget: [what a session is given from other namespaces](../namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces); working-memory note, profile, the session's memory stack, recent runs with `LOOM_CONTEXT_RUNS`; and the memories, decisions and procedures a search for the project finds or, where a new or cleared conversation's prompts get the recall, the pinned and newest ones, listed), one line naming an indexed checkout's code namespace and the repository's memory tag (left out in a new session whose MCP connection carries the checkout: the server then applies both), a line naming the [repository groups](../code-index/repository-groups.md) that hold the repository, with `LOOM_CODE_PRIMER_BUNDLE` set the repository's indexed files when they fit that budget and the primer stays within 10,000 characters (`code.read`), with `LOOM_SESSION_BRIEF_PRIMER=on` a line naming the project's saved session briefs, a task-inbox line (`task.counts`) that leaves out the question inboxes, whose questions for you are a notice ([needs attention at session start](#needs-attention-at-session-start)), a few lines naming the collections the token can read (`collection.list`), a line telling the agent the switches to give a person who asks it not to save or recall something ([off the record](#off-the-record)), and a line when [the instruction block](#the-instruction-block) needs setup. With no request, it also adds `export LOOM_RUN_ID='<run id>'` (the run id `LOOM_RUN_ID` held when Claude Code started, else `cc-<session id>` or the id `run.begin` answered) to the file Claude Code names in `CLAUDE_ENV_FILE`, for [the Loom-Run trailer](../runs.md#the-loom-run-trailer); none on Windows or for a session that starts off the record | `LOOM_INJECT_CONTEXT=false`, `LOOM_CODE_MAP=false`, `LOOM_TASK_INBOX_LINE=off`, `LOOM_COLLECTIONS_LINE=off`, `LOOM_SETUP_LINE=off`; the run id line: `LOOM_RUN_LEDGER=off` |
| UserPromptSubmit                                                                                                                         | `loom-prompt-pack.mjs`      | no request with `prompt_pack` off; at its default no prompt text unless this Loom holds the checkout's own repository ([what a prompt gets](#what-a-prompt-gets)); otherwise up to three `code.search` pointers for the prompt, only when the index rates its answer low-risk or the pick worded it `high` or `medium` (with `LOOM_PROMPT_PACK_MIN_CONF` set, from that confidence instead) and then only the answer's places to edit, one pointer per place: a definition, a unit of a file the hook does not hold to definitions (not the leading comments and imports of a C#, PHP, Kotlin, Swift or Scala file), a document or a test when the prompt names it or asks for one, a Python migration or a release script only if named, and module-level code when it asks for tests or as a first pick; below them the test line for a pointer whose definition the prompt names ([the test gate](#the-test-gate))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `LOOM_PROMPT_PACK=off`; `LOOM_PROMPT_CONTEXT=off`                                                                                                                          |
| UserPromptSubmit                                                                                                                         | `loom-prompt-rows.mjs`      | for a prompt that reads as a bug report, with or without pointers, the repository's test cost line, command conventions lines and command cost line, from one `memory.get` each unless the session keeps the row, waited for 2.5 s at most; it sends no prompt text and needs the memory plane alone, so `prompt_pack` off and `mode=memory` keep the lines and `prompt_context` off removes them ([what a whole run costs](#what-a-whole-run-costs), [command conventions](#command-conventions), [command cost](#command-cost))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `LOOM_TEST_REPORT=off`; `LOOM_PROMPT_CONTEXT=off`                                                                                                                          |
| UserPromptSubmit                                                                                                                         | `loom-prompt-recall.mjs`    | one bounded `context.pack` recall for the prompt (memories, decisions, procedures, and for a prompt with a history cue the past-session turns that hold its words), the memories injected only when memory does not abstain: whole records, none of code as it was before a commit the checkout already has and not a test cost, command conventions or command cost row of the repository that the session has in its own lines; of a record linked to a file of the checkout that the prompt does not name, one line: its key and the file                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `LOOM_PROMPT_RECALL=first` (default) / `on` / `off`; `LOOM_PROMPT_CONTEXT=off`                                                                                             |
| UserPromptSubmit                                                                                                                         | `loom-run.mjs`              | opens the session's run (`run.begin`, `run_id = cc-<session_id>`, goal = the first prompt, with the checkout's repository, branch, `HEAD` and merge base); the prompt does not wait for it. Once the begin is answered, every prompt reports the turn open (`run.progress`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_RUN_LEDGER=off`                                                                                                                                                      |
| PreToolUse (Read, Grep; Bash running a program the shunt judges (cat … rg, gh); and the Loom rename-plan tool (`loom_code_rename_plan`)) | `loom-code-shunt.mjs`       | the code shunt and the tracker shunt ([next section](#the-code-shunt))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `LOOM_CODE_SHUNT=off`, `git config loom.codeShunt off`, `LOOM_TRACKER_SHUNT=off`                                                                                           |
| PostToolUse (Read, Grep, Bash)                                                                                                           | `loom-file-context.mjs`     | what Loom knows about each file the call read (`memory.for_file`): your rules and the repository's shared rules and design decisions, on the read's result; once per file per session and agent context, without the records the session already holds; then the document sections that cover the file                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `LOOM_FILE_CONTEXT=off`                                                                                                                                                    |
| PreToolUse (Edit, Write, MultiEdit, NotebookEdit)                                                                                        | `loom-file-context.mjs`     | before the first edit of a file in the run, while the server's `run_intent_hook` is on, `run.intent` with the file's path, waited at most 800 ms, and a line for each other active run on the same file or symbol ([before an edit](../runs.md#before-an-edit)); the same block before an edit of a file not shown yet in this agent context, or shown more than 30 min ago; then up to three lines naming the sections that describe the file's symbols, those the edit names or changes first                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `LOOM_FILE_CONTEXT=off` (the block); `LOOM_RUN_LEDGER=off` (the intent)                                                                                                    |
| PostToolUse (Loom tools)                                                                                                                 | `loom-mentor-hint.mjs`      | lifts a result's `hint` into context, once per hint code per session                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_MENTOR_HINTS=off`                                                                                                                                                    |
| PostToolUse (Edit, Write, MultiEdit)                                                                                                     | `loom-blast-radius.mjs`     | one line from `code.impact`: callers, tests reaching the change, co-change files not yet touched; on a file's first edit, the test gate's line beside it in place of the tests; where the server serves `run.intent`, the edit's diff outline to it, and a line for each other active run that changes the changed symbols, or whose code calls them or is called by them                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `LOOM_BLAST_RADIUS=off` (the line); `LOOM_RUN_LEDGER=off` (the intent)                                                                                                     |
| PostToolUse (Bash, PowerShell)                                                                                                           | `loom-test-gate.mjs`        | for a file the command changed that has a test of its own, that test's command and what the index knows of it (`code.test_gate`); once per file and per test per session, on the tool result; nothing for a file with no such test or after a command that only reads ([the test gate](#the-test-gate))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `LOOM_TEST_GATE=off`                                                                                                                                                       |
| PostToolUse, PostToolUseFailure (Bash)                                                                                                   | `loom-test-report.mjs`      | after a test command whose output names no failure's reason, a digest of the result file its pytest run wrote: totals and failures grouped by message; no request; it notes what a pytest run of one test file cost for the session's end ([the test report](#the-test-report))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `LOOM_TEST_REPORT=off`                                                                                                                                                     |
| PreToolUse (Bash, for a command that names `pytest`)                                                                                     | `loom-test-limit.mjs`       | gives a shell call that runs the repository's slow test file whole the timeout its test cost line named, where a call can ask for it and the call has a shorter one; the command is unchanged; no request                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `LOOM_TEST_REPORT=off`                                                                                                                                                     |
| UserPromptSubmit                                                                                                                         | `loom-record.mjs`           | the prompt's one process: runs `loom-prompt-pack`, `loom-prompt-rows` and `loom-prompt-recall` in the hook and prints their context as one answer, writes the run's begin to the session's run state, notes the turn open, and hands the prompt's recording scripts (`loom-run`, the namespace audit) to a detached process                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | each script's own                                                                                                                                                          |
| PostToolUse, PostToolUseFailure, PreCompact, Stop, SessionEnd                                                                            | `loom-record.mjs`           | the event's one process: runs the scripts the session waits for in the hook (the PostToolUse rows above, each for its tools, the test report after a failed call too, and the Stop gates below) and prints their answers as one, and runs the event's recording scripts (the other rows for those events) in one process: detached after a tool call the capture script records something of or whose run report is due, at Stop and at SessionEnd, so the session does not wait for their requests and the client cannot cancel them, and in the hook itself before a compaction                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | each script's own                                                                                                                                                          |
| PermissionRequest, Notification, Interrupt, PreToolUse (AskUserQuestion)                                                                 | `loom-record.mjs`           | hands the run's wait or turn to `loom-run.mjs` in a detached process, which reports it (`run.progress`): `asked_in_session` for a question the agent asks, `permission` for a permission prompt or an auto-mode choice (`permission_prompt`, `agent_needs_input`), the turn ended at an interrupt or an `idle_prompt`; the hook prints nothing, so a permission prompt is the person's to answer                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `LOOM_RUN_LEDGER=off`                                                                                                                                                      |
| PostToolUse, PostToolUseFailure (any tool)                                                                                               | `loom-capture.mjs`          | one episodic observation per tool call (`observe.record`); a failed call is typed `error`. The run's report (`run.progress`) with what the call did (`last_action`), the checks a shell call ran and the commit, push or pull request it made ([data handling](#data-handling)), at once when it clears a wait, follows a Stop, ran a check or made a commit, push or pull request, else at most once a minute; `run.intent` with the files the call changed or moved that the run has not recorded; after an answered AskUserQuestion, one `decision.record` per answered question ([data handling](#data-handling))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | none; `LOOM_RUN_LEDGER=off` (the run's report, intent and decisions); `capture_asked_decisions=false` (the decisions)                                                      |
| Stop, SessionEnd                                                                                                                         | `loom-conversation.mjs`     | appends new chat turns to the conversation plane (`conversation.append`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | `LOOM_CAPTURE_CONVERSATIONS=false`                                                                                                                                         |
| Stop                                                                                                                                     | `loom-usage.mjs`            | posts the session's token usage to `cost.record_turns`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `LOOM_USAGE=off`                                                                                                                                                           |
| Stop                                                                                                                                     | `loom-run.mjs`              | reports the turn ended (`run.progress`) with the branch, `HEAD` and merge base, and, where the namespace has conversation logging on, the reply's first sentence as `doing`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_RUN_LEDGER=off`                                                                                                                                                      |
| Stop                                                                                                                                     | `loom-test-gate.mjs`        | off unless the install turns it on (`stop_test_gate`, or `LOOM_TEST_GATE=stop`): for changes this session made, blocks "done" once with the tests `code.test_gate` says the change obliges, unless a test runner ran since the last code change or your latest prompt ends with "Do not run the tests"; with `LOOM_TEST_GATE=block`, unless pytest ran the named tests to its summary line and nothing was edited or run since ([the test gate](#the-test-gate))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `LOOM_TEST_GATE=off`                                                                                                                                                       |
| Stop                                                                                                                                     | `loom-validate-gate.mjs`    | blocks once when `namespace.validate` finds errors or warnings on the memory keys this session wrote                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_VALIDATE_GATE=off`                                                                                                                                                   |
| Stop                                                                                                                                     | `loom-namespace-health.mjs` | one line when `namespace.audit` finds a critical misuse of the namespace, pointing at the `loom-optimize` skill; the audit is asked once per session, by the first prompt's detached process, and told at a Stop; else, at most once a session and never beside that line, the [capture review](#capture-review) line                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `LOOM_NAMESPACE_HEALTH=off` (the audit); the capture-review line follows capture review's switch                                                                           |
| Stop, PreCompact, SessionEnd                                                                                                             | `loom-working-memory.mjs`   | refreshes the working-memory note (`session:<project>`): goal, git status, files edited, the last check with its result, last reply; at SessionEnd only for a session that ended inside a turn just then (the transcript's last prompt, tool result or reply row is a tool call, a tool result or a prompt with no reply after it, written within the last 15 minutes: a turn limit, a signal, a failed request), never for a session whose last turn finished or one closed long after its last row; the primer of a new conversation on another branch than the note names leaves it out                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `LOOM_WORKING_MEMORY=off`                                                                                                                                                  |
| Stop, PreCompact, SessionEnd                                                                                                             | `loom-capture.mjs`          | crystallises the session (`observe.crystallize`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | none                                                                                                                                                                       |
| PreCompact, SessionEnd                                                                                                                   | `loom-session-brief.mjs`    | revises the branch's session brief (`session.brief_save`, key `auto/<project>/<branch>`), naming the session's run, whose change summary takes the done items and dead ends the save adds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `LOOM_SESSION_BRIEF=off`                                                                                                                                                   |
| SessionEnd                                                                                                                               | `loom-run.mjs`              | closes the run (`run.complete`, `outcome: none`, the last reply as the final response, the session's checks again under the ids they were sent with, and the commits made since the run began)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | `LOOM_RUN_LEDGER=off`                                                                                                                                                      |
| PreCompact, Stop, SessionEnd                                                                                                             | `loom-session-memory.mjs`   | hands the session's turns to `memory.set_from_messages(defer=true)`, which extracts facts and writes the session summary, in windows: the turns since the last window before every compaction, at a Stop once 40 user and assistant turns follow it (`LOOM_SESSION_MEMORY_EVERY_TURNS`) or once two do and it is 30 minutes old (`LOOM_SESSION_MEMORY_IDLE_MINUTES`), and the rest at SessionEnd, so a session that is never ended has had its turns extracted up to its last window. Up to 20 turns before a window ride as `last_messages`. A window with under 40 bytes (UTF-8) of user and assistant text is not sent and its turns join the next one; a session that ends with only that much gets no facts and no summary. The changed files ride the hand-off at SessionEnd alone, and a session whose last turns went in an earlier window names none. A per-session cursor in the temp directory marks where the next window starts. It moves before the post goes to the detached flusher, which puts it back when the post fails. No lock is taken: a flusher killed after a failed post and before it restores the cursor loses that window, and two hooks of one session that overlap between reading the cursor and moving it send one window twice, which the write path's duplicate handling absorbs. The summary keeps the facts of the session's earlier windows ahead of a later one's; a server that predates windows writes each window's own summary. The hand-off at SessionEnd carries one `memory.set` of what a slow whole run of one test file cost, one of the repository's command conventions row and one of its command cost row, whether or not the turns are sent ([what a whole run costs](#what-a-whole-run-costs), [command conventions](#command-conventions), [command cost](#command-cost))                                                                                                             | `LOOM_SESSION_MEMORY=off`                                                                                                                                                  |

The plugin's hooks and its MCP header helper (the script that adds the token to Loom's MCP
requests) run `node`, `git` and `grep` on your machine: `git` reads the checkout's
remotes, branch, `HEAD` commit, its merge base with the remote's default branch, the
commits made since the run began, the committer identity, status and diffs, and `grep`
searches uncommitted files
for the pattern of a grep the plugin redirects to the code index. The `loom-session`
skill's brief script also runs `git log` for the commits since the last brief. The test
gate (the hook that names the test of a file you change) runs no Python:
for a pytest test it picks the interpreter of the checkout's virtualenv, the active one
(`VIRTUAL_ENV`) or a `python3` or `python` on `PATH`, checking that the interpreter's file
exists without running it.

The plugin names the oldest Loom server its hooks support (`MIN_SERVER_VERSION` in `lib/server-version.mjs`). SessionStart reads the server's `version` from the `GET /v1/health` answer it already requests and, when that version is older, prints one `loom:` line naming both versions and asking for a server upgrade. The session goes on either way; an unreachable server, an answer other than 2xx, a server that reports no `version`, or a version that is not SemVer prints nothing. The `loom-status` skill (`bin/loom-client-status.mjs`) reports the same as a warning. The minimum rises with the release that first serves what a hook needs, so between that hook's merge and that release a server of the previous release gets no warning.

**Why the run closes with `outcome: none`.** The hook knows the session ended, not
whether it succeeded, and it never guesses which memories the agent relied on. An agent
that knows its outcome calls `run.complete` itself.

**A session that never ends.** A closed terminal or a killed host fires no SessionEnd,
so the hook sends no `run.complete`. The server closes that run once no request has
named it for `LOOM_RUN_IDLE_CLOSE_SECONDS` (4 hours by default): `completed`,
`outcome: none`, its memories kept, `metadata.closed_by` set to `idle`. A SessionEnd
that arrives later replaces that close
([a run its client never completes](../runs.md#a-run-its-client-never-completes)).

**What is stored where.**

- Conversation turns are stored only when the namespace has conversation logging on
  (off for a new namespace; `conversation.set_logging`). `conversation.append` succeeds
  even when it drops a turn. See [conversations and sessions](../conversations-and-sessions.md).
- Raw observations become durable memories only when the server runs the
  `observe_extract` worker (`LOOM_OBSERVE_EXTRACT_ENABLED=true`, which needs LLM and
  embedder credentials; see [configuration](../../reference/configuration.md#extraction)).
- Session memory is independent of logging: `memory.set_from_messages` writes facts and
  a summary, and keeps the turns it was given as their source evidence.

**Safety.** A hook never blocks the agent on the network.

- The scripts that only record (the run's open and close, tool observations, conversation
  turns, usage, the working-memory note, session memory, the session brief) do not hold
  the session at a prompt, after a tool call, at Stop or at SessionEnd: one launcher
  (`hooks/loom-record.mjs`) writes the event to a private file,
  starts one detached process that runs them, and exits. A tool call the capture script
  records nothing of is handed to no process: a meta tool in every mode, and in code mode
  every call of a session that asked the index nothing. That process outlives the hook
  and the client's process, so a session's close lands after the client has exited and
  the client cannot cancel it. It does not outlive a machine or container that is torn
  down when the client exits, which loses what the process had not sent by then: such a
  host sets `LOOM_SESSION_END_WAIT=true`, and the SessionEnd hook sends the session's
  close itself (**SessionEnd budget**, below).
- The launcher also runs, in its own process, the scripts whose answer the session waits
  for and prints what they answered as one answer, so an event starts one process: at a
  prompt the code pointers, a bug report's test cost, command conventions and command cost
  lines and the
  recall, after a tool call the file's memory, the mentor hint, the blast radius and the
  test line (the last only after a command that may have written a file), at Stop the
  gates the install runs. Each script's text is unchanged and on a line of its own; gates
  that hold the same stop give one block. A script that throws, or is still running when
  the wait for its answer is over, has no answer, and the others keep theirs. Before a
  tool call the host starts the one script wired for the tool, and before a shell command
  none unless the command runs a program the shunt judges.
- Before a compaction the launcher runs the event's scripts itself and returns when they
  have, so the working-memory note is written before the compaction's primer reads it.
- The namespace audit is asked once per session by the first prompt's detached process,
  and the first Stop that finds its verdict tells it. A Stop asks in place only when
  that process died before its answer.
- Their writes are fire-and-forget; slow ones (conversation, session memory, session
  brief) go to a detached flusher (`hooks/loom-flush.mjs`), and the code hook's events to
  their own (`hooks/loom-code-events-flush.mjs`).
- Every request aborts after 5 × the `/v1/health` round trip, clamped to 3–8 s and cached
  six hours per server. `LOOM_HOOK_TIMEOUT_MS` and `LOOM_HOOK_EXIT_MS` override it.
- Errors are swallowed. Only the primer waits for a body; if it fails, the session starts
  without it. With no token or no server, every hook exits 0.

**SessionEnd budget.** Claude Code shares about 1.5 s across all SessionEnd hooks and
ends the ones still running. The plugin's one entry, the launcher, hands the event to a
detached process and returns, so it needs no more: the run's close, the extraction's
start, the last turns, session memory and the brief are sent by a process the client
does not end. A machine or container torn down the moment the client exits ends that
process too. With `LOOM_SESSION_END_WAIT=true` in the session's environment the hook
sends them itself and returns when the run's close is answered, about half a second
against a server that answers at once; `CLAUDE_CODE_SESSIONEND_HOOKS_TIMEOUT_MS` raises
the client's budget for a slower one
([headless sessions](../../guides/headless-bots.md#the-plugin-loaded-by-path)).

### Needs attention at session start

Where the memory plane runs, the SessionStart primer ends with at most one
`## Loom: needs attention` section, and a session start shows you at most one notice.
The section holds at most three lines of at most 40 tokens each (a trailing link apart)
and 150 tokens in all; what does not fit is counted in one `Also waiting:` line, as
far as that line fits. Of the operator gap, auto memory, ended note and capture review
gap lines, only the first due prints; the others are counted in `Also waiting:` and print
at a later start. It counts inside `LOOM_CONTEXT_TOKEN_BUDGET`: a primer that
would go over loses whole lines from the end of the memory primer, and nothing else is
cut. A primer already over the budget without the section, as when `context.pack`
serves the other namespaces' section on top of it, loses only the section's size.

| Line                                                                                                                                  | When                                                                                                                                                       | How often                                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `Out of date: <key> "<excerpt>" — PR #<n> merged <date>.`, then one line on asking you once                                           | a memory of yours tagged with the checkout's repository calls a PR or issue unfinished, and the item has since merged or closed                            | every session start until it is resolved                                                     |
| `<n> memories in <namespace> conflict; if a recalled memory looks contradictory, tell the user and link <queue>.`                     | `conflicts.list` counts conflicted memory rows in the namespace                                                                                            | once a week, sooner when the count rises                                                     |
| `unavailable: session search over extracted turns — …; the Loom operator sets LOOM_EXTRACTION_QUEUE_ENABLED=true`                     | the server's `/v1/health` says its extraction worker is off                                                                                                | once a week                                                                                  |
| `unavailable: session search by meaning — …; the Loom operator sets LOOM_EMBEDDING_MODEL`                                             | the server's `/v1/health` says it runs the fake embedder                                                                                                   | once a week                                                                                  |
| `Ask the user whether to pin <offer id> (corrected in <n> sessions); accept only on yes, decline on no: <instruction>`                | you gave the agent the same correction in two or more sessions ([offers](../memory/user-corrections.md#offers))                                            | when it first appears, again when its count rose and a week passed, or once you undecline it |
| `<n> Claude Code auto memory notes for this project sit beside Loom; …`                                                               | auto memory is on and this project's folder holds notes                                                                                                    | once a week, sooner when the count rises                                                     |
| `Claude Code auto memory was written although settings say off; …`                                                                    | a note is newer than the time auto memory was first seen off                                                                                               | once a week                                                                                  |
| `<n> session or branch notes ended since <d Mon> (<keys>); offer to apply one everywhere with loom_op memory.apply_everywhere.`       | a startup `context.pack` counts your session and branch memories of the repository that ended since it last answered, and names the keys that fit the line | once a week                                                                                  |
| `<n> memories for <repo> could become rules in <file>. At a natural break, offer once to add them (loom-promote skill).`              | a background plan counted 2 or more rules for the repository                                                                                               | once a week at most, per repository                                                          |
| `<n> memories from the user's recent sessions are waiting for review. Do not ask now; if the user asks, follow loom-memory "Review".` | [capture review](#capture-review) holds memories in a namespace that is yours                                                                              | every session start while some wait                                                          |
| `unavailable: capture review — …`                                                                                                     | capture review is on, and the namespace is not yours under this token                                                                                      | once per token                                                                               |
| `unavailable: out-of-date checks — …` or `partial: out-of-date checks (merged PRs only) — …`                                          | nothing is out of date, the checks are off or partial for the repository, its operator can fix that, and a memory here already names one of its items      | once a week; once per cause where no memory can be checked yet                               |

The rules line is the [offer at session start](../memory/repo-instructions.md#the-offer-at-session-start)
of the repository's rules.

`loom-status` shows every session search gap the server reports, each on its own
`session search` row, every time it runs; the section prints only the first, once a week.

After an offer's line the section adds one line that names the ops the agent answers an
offer with (`memory.user_corrections.accept` on yes, `.decline` on no) and asks it to check
with you before pinning a correction for everyone in the namespace. The offers share the
section's last slot, which prints one line a start, so a second offer, or one behind an
operator gap, is counted in `Also waiting` and printed at a later start.

**Out-of-date memories.** The out-of-date lines come first in the section and never fold
into `Also waiting:`: up to two memories under Claude Code and one under Codex, the newest
first, with the others counted. A hand-wired client, whose notice is the section's first
line, gets no out-of-date lines: its memories stay in the primer with their label. They are
your own memories of the checkout's repository that a merged or closed PR or issue made
[out of date](../../concepts/memory.md#memories-made-stale-by-a-pr-or-issue): ones you
wrote, or any in a namespace that is yours, neither of high sensitivity nor waiting for
review. A teammate's keeps its label in the primer. The line under them asks the agent to
ask you once, before relying on one or at the end of the task, whether to update, delete
or keep each, and to change nothing without an answer; the question is the session's one
question, so no other line asks one. A memory listed here is left out of the primer's own
sections. The checks need the repository indexed with PR history
(`LOOM_CODE_PR_HISTORY_ENABLED=true`), a token that reads closed issues for issues and,
for a repository added through self-service, a token given when it is added. On
a server without sign-in, memories written with no token are yours, and keeping one names
`actor "process:you"`. When nothing is out of date and the checks are off or partial for a
reason the operator can fix, the gap line says so instead. `loom-status` shows the
repository's state on an `out-of-date checks` row.

The notice is the first of these that is due:

- **A shared namespace that records everyone.** Where `namespace.get` says recording is on
  and the namespace is not yours, once on this machine and again after each new turn-on:
  "Loom: _namespace_ now records everyone's coding sessions (prompts and text replies,
  secrets removed), and its members can search them. Delete one of yours: Conversations →
  the session → Delete my session. Older sessions may need an admin of _namespace_ to
  delete them." Where recording was on before its change time was stored, it reads
  "records" for "now records".
- **What the code hook records.** In a checkout of an indexed repository, once per
  repository and namespace on this machine, unless `LOOM_SHUNT_REPORT=off`: "Loom records
  this session's code lookups and the paths and line ranges of the local reads and
  searches its code hook checks, never file contents. The maintainers of _repo_ can see
  them.", then what `LOOM_SHUNT_REPORT=off` and `LOOM_CODE_SHUNT=off` each stop.
- **A token that writes as a person where review holds agents.** Once per namespace on
  this machine, where `namespace.get` answers `document_rules_note`: "Loom: This
  session's Loom token writes as a person (_subject_): document protection and Agent
  drafts in _namespace_ do not hold its writes. Use a coding-agent token (Settings ›
  Tokens) so they apply." ([what protection does not stop](../living-documents.md#what-protection-does-not-stop))
- **A token that writes as itself.** A Standard dashboard token, or a token from
  `loom mint-token` without `--user-token`, in the namespace its creator owns finds only
  the sessions it wrote there while recording is off. Once on this machine you see:
  "Loom: this token writes as itself, so in _namespace_ it finds only the sessions it
  wrote. Create a "My coding agent" token (Settings → Tokens) and use it here to find all
  of yours." With `record_sessions` on it ends "record_sessions needs it too.", and
  turning that option on shows it once more. A server whose `namespace.get` does not
  answer `own_with_personal_token` never shows it.
- **`record_sessions` in a shared namespace.** Once: "Loom: record_sessions turns recording
  on only in a namespace you own; _namespace_'s recording is set by its admin."
- **Who sees your runs.** In every mode, once per server, namespace and repository on this
  machine, where the server shows run presence (`run_presence_scope` in its health answer)
  and its code index holds the checkout's repository: "Maintainers of _owner/name_ see your
  active Loom runs on it: you, the agent, client and namespace, the branch, files and
  symbols, the state (working, waiting, stuck), check results, the number of open
  questions and PR numbers; for runs linked to your PRs, also their start, outcome and
  requirement ids. They never see goals, summaries, replies or commands. Turn this off with
  the plugin option run_presence. This applies to runs you start from now on." Under
  `LOOM_RUN_PRESENCE_SCOPE=readers` it begins "Everyone who reads _owner/name_'s code index
  sees …", and a server that widens the audience shows it again. Until a start showed it,
  your runs on the repository share no presence; with `run_presence=false` it is not shown.
- **User corrections are counted.** Once per namespace on this machine, where
  `memory.user_corrections.list` says the namespace counts them: "Loom counts user
  corrections in _namespace_: it notes each turn where you correct the agent and offers to
  pin one you repeat. …", with who sees the notes and how to stop it. Until you have seen
  it, the session capture declares no user correction.
- **The code hook answers nothing in this checkout.** At most once a day per checkout,
  sooner when the cause changes: "The Loom code hook answers nothing in this checkout: the
  server does not hold its base commit _sha_. Push or pull, then the index can answer." The
  same notice names the other two causes: the server is older than the plugin, or more
  files differ between the checkout and the indexed commit than the hook compares
  ([only files unchanged since the indexed commit](#only-files-unchanged-since-the-indexed-commit)).
- **A correction you repeated.** For the first offer due, whether its line is printed or
  counted in `Also waiting`: "Loom: you corrected the agent on "_instruction_" in _n_
  sessions (_date_ _goal_; …). Your agent will ask whether to pin it." and a link to the
  Memories page.
- **Memories waiting for review.** With the waiting line in the section: "Loom: _n_
  memories from your sessions are waiting for review. Say "review Loom memories" when
  you have a minute.", at most once a day.
- **Questions agents asked you.** Where the memory plane runs, at most once a day while they
  wait: "2 agent questions for you in questions-_namespace_: answer them in the Loom
  dashboard or with `loom questions`." It counts the open questions in the namespace's
  question inbox addressed to you or to no one in particular, never a teammate's, from the
  task-inbox line's `task.counts`
  read: a server that does not mark the questions for you shows none, and
  `LOOM_TASK_INBOX_LINE=off` turns it off with the line. The agent's own line leaves those
  questions out, so it is never invited to answer one
  ([questions](../tasks-and-decisions.md#questions)).
- **Answers you give in a session are recorded.** Once per server and namespace on this
  machine, where the memory plane and the run ledger run and the namespace's conversation
  logging is off:
  "Loom records the answers you give to an agent's questions in your sessions as team
  decisions every reader of _namespace_ sees, also while conversation recording is off. Turn
  this off with the plugin option capture_asked_decisions." Until a start showed it, no
  answer of yours in that namespace is recorded while its logging reads off
  ([data handling](#data-handling)).
- **Conflicted memory rows.** "Loom memory review needed: _n_ conflicted rows need
  attention. Review the namespace queue: _link_", at most once a day unless the count
  changes.
- **Native memory beside Loom.** Once per memory folder on the machine, and again after
  auto memory is newly turned on or a note is written while settings say off: "Loom:
  Claude Code auto memory keeps _n_ notes for this project beside Loom.", then how to
  switch it off, naming the settings file, managed settings or environment variable that
  turned it on, and the [how-to](../../guides/use-loom-with-native-memory.md).
  `native_memory=both` (the option, `LOOM_NATIVE_MEMORY=both` or `"native_memory": "both"`
  in `~/.loom/config.json`) drops the line, and shows the notice only after auto memory is
  newly turned on or written while off. `loom-status` and `loom doctor --client` show the
  same state on a `native memory` row.

A server that does not answer `own` shows none of the notices on a shared namespace, a
token that writes as itself and `record_sessions`.

**`record_sessions`.** With the option on (or `LOOM_RECORD_SESSIONS=true`, which
`loom install --client claude-code --record-sessions` writes into `~/.claude/settings.json`,
or the `settings.json` of `CLAUDE_CONFIG_DIR` when set),
a session start in a namespace that is yours, whose recording switch nobody ever set
(`namespace.get` answers `logging_never_set: true`), calls `conversation.set_logging` with
`enabled: true` once. The server then holds a change time, so a turn-off on the
dashboard or by the agent stands. A refusal or no answer changes nothing until the next
session. With recording on in your own namespace, the primer tells the agent how to stop it
when you ask: on its recording line, or on a line of its own where the toolset lists no
conversation tool, as the default `coding` one does.

Claude Code shows the notice above the session. Under Codex or a hand-wired client it is
the section's first line, `Tell the user once: …`, for the agent to pass on. The once and
weekly markers are files under `~/.loom/state/` (directory mode 0700), so a reboot or a
cleared temp directory does not show them again; remove one there to see its line or
notice again. `LOOM_INJECT_CONTEXT=false` turns the section and the notice off with the
primer.

### Capture review

With capture review on, memories Loom learns from your sessions are not used until you
keep them, and what your agent saves on purpose is not held. It applies in a namespace
that is yours alone, under a token that acts as you: a sign-in, a "My coding agent" token
from Settings → Tokens, or `loom mint-token --user-token`. A Standard dashboard token or a
default `loom mint-token` token is its own writer, so in your `personal-*` or self sign-up
namespace capture review is unavailable with it, and the session start's
`unavailable: capture review` line names the token. A personal namespace another person
shares with you reads as shared: memories from your sessions there are saved and used as
before.

**Turning it on.** The first of these that is set wins:

1. `LOOM_CAPTURE_REVIEW` (`on` or `off`) in the shell that starts Claude Code.
2. `capture_review` in `~/.loom/config.json`, which saying "hold Loom memories" or "stop
   holding Loom memories" in a session writes. It covers every session on this machine.
3. The `capture_review` plugin option, off by default.

**Going through them.** Say "review Loom memories". The agent runs the plugin's script
(`bin/loom-memories-waiting.mjs`, through the `loom-memory` skill), shows up to ten
memories, oldest first, and suggests keeping, dropping or rewriting each. A memory nobody
decided says `undecided` in its note, `undecided, said=assistant` when the assistant
alone said it, and one legend line under the list explains them. Nothing is applied
until you answer: "ok" applies the suggestion, "ok, but keep 4" changes one,
"2: <new text>" rewrites one, and "later" applies nothing. Keeping a memory that updates
an older one replaces the older one. The agent relays one line of what was kept, edited
and dropped, which quotes each kept memory that the assistant alone said or nobody
decided as now recorded as your decision; say "undo" to bring the dropped ones back. Ask
for another round whenever you like. A sensitive memory is never listed in the session:
the line names the command that shows it, `loom proposals show <key> --namespace <namespace>`,
or the dashboard.

**Waiting and dropping.** A memory that was offered to you and has waited 14 days is
dropped, with one last offer 3 days before. The session start counts what waits with one
`memory.proposals` call: the primer's needs-attention line tells the agent, and the
notice tells you. At most once a session, at a natural break (an interactive session,
after 10 turns or a commit, at a reply that asks you nothing), the agent's reply ends
with one line from Loom: the offer once 3 or more memories wait or some are dropped in 3
days; with capture review off, after you corrected memories Loom saved this week, the
switch; after two offers in 3 weeks that you left, how to stop holding. Agent mode, CI
and `claude -p` sessions get no such line.

**Turning it off with memories still waiting.** "stop holding Loom memories" has new
memories used right away. The memories already waiting in the current namespace stay
held until you keep them, and its line names how many; each other namespace's are counted
at the next session there. They are dropped once they have waited 14 days, with one last
offer 3 days before. While `LOOM_SESSION_MEMORY=off` no capture runs, so nothing is
dropped; with capture review off, Loom then stops mentioning them except in
`/clickhouse-loom:loom-status`.

**Status.** `/clickhouse-loom:loom-status` has a `capture review` line: on or off and
which switch set it, and in a namespace that is yours, how many memories wait and how
many are dropped in 3 days. `loom doctor --client` checks the same switch and namespace.

Capture review needs a server that holds session memories for review; with an older one,
the line reads `unavailable: capture review — the server does not support it yet`.

### What a prompt gets

Two lookups can answer a prompt before the model reads it. Memory recall sends the first
2,000 characters of the prompt and the code search the first 2,000 characters of its
search text, secrets redacted, to the server, and what comes back is added to the
request as additional context. The code search also sends a prompt of more lines or
characters with its lines, redacted and cut at 20,000 characters: the index reads the
frames of a pasted traceback and the names a prompt spells as code from that text. For a
long prompt that pastes a block, a name the prompt writes without an owner does not get
its class, struct or Java record served directly after the first result
([query patterns](../../architecture/code-index-architecture.md#query-patterns) gives
the rule, and the owners to spell the type with). A server with
`LOOM_CODE_SEARCH_REPORT_PROSE` on also searches a long bug report by the prose of the
text sent with its lines, without the code it pastes.

| Install option   | Variable              | Default | Effect                                                                                                                                                                                                                                                                                       |
| ---------------- | --------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `prompt_pack`    | `LOOM_PROMPT_PACK`    | `auto`  | `auto`: where this Loom holds the checkout's own repository, each prompt is searched in its index and up to three pointers are added (`loom-prompt-pack.mjs`); elsewhere no prompt text is sent. `on`: each prompt is searched in whatever index Loom matched to the checkout. `off`: never. |
| `prompt_recall`  | `LOOM_PROMPT_RECALL`  | `first` | `first`: memory is asked once, on the first qualifying prompt of a session (`loom-prompt-recall.mjs`). `on`: every one. `off`: never, and the SessionStart primer of a new session searches memory for the project instead of listing its pinned and newest rows.                            |
| `prompt_context` | `LOOM_PROMPT_CONTEXT` | on      | Off: neither lookup runs, whatever the two rows above say, and a bug report gets no test cost, command conventions or command cost line. Nothing is added to a prompt and its text goes to no lookup.                                                                                        |

A variable outranks its option. Codex and a hand-wired client have no install option
and set the variable.

A prompt that reads as a bug report (twelve words or more, or the vocabulary of a failure,
and no named question, slash command or prompt that `loom-prompt-pack.mjs` skips) also
gets the lines of three memory rows of the checkout's repository: the test cost line
([what a whole run costs](#what-a-whole-run-costs)), the command conventions lines
([command conventions](#command-conventions)) and the command cost line
([command cost](#command-cost)). A script of their own reads the rows by key
(`loom-prompt-rows.mjs`). It sends no prompt text and needs the memory plane and no code
index, so the switches act as follows:

- `prompt_pack` off leaves the lines: they still come, and the session's shell commands
  are still counted for the conventions;
- `mode=memory` keeps the lines, as does a checkout that no index holds;
- `prompt_context` off removes the lines too, and with them the count;
- `test_report` off removes the lines and leaves the two lookups as they are.

`prompt_pack` has three values:

- **At `auto`, the default, a prompt goes only to the index of the checkout's own
  repository.** The hook reads what the last repository lookup found for the checkout:
  the entry the SessionStart hook writes, which the hooks around a read, a search or an
  edit renew once it is ten minutes old.
  - **The checkout's own repository is in an index the session reads:** the prompt is
    searched. That is the repository at the checkout's `origin` remote, host included.
    The server says which host each entry's repository is on (`repo_key` in `code.repos`,
    from the entry's remote), and the plugin compares it with the host and path of the
    origin. A server that does not send it is taken at its word only for an entry added
    by its remote, which is named `owner/name` on GitHub and `host/owner/name` on any
    other host. An entry the operator configured is named freely, so on such a server it
    is not searched under `auto` (a server before 1.4.0); `prompt_pack` `on`
    searches it. The host is the one the remote's URL spells, so a remote written with an
    alias of the SSH configuration (`git@work:owner/name`) is not recognised;
    `/clickhouse-loom:loom-status` shows the host it read.
  - **Loom matched another repository's index to the checkout:** the prompt is not sent
    to it. That covers the `upstream` remote's index or another remote's, the index of
    the repository the origin is a fork of, the one `code_repo` names, and one whose
    owner and name match on another host.
  - **This Loom holds no index of it, or none the session reads:** for ten minutes
    after that answer the hook sends no request at all. An install that uses Loom for
    memory alone, or a Loom that does not hold the repository, sends the code index no
    prompt text.
  - **No lookup has answered in the last ten minutes**, the one the session made as it
    started ran out of time, or one with less time than the prompt's bound (the code
    hook's 2 s, the file context's 1 s) went unanswered: the hook asks itself, so the one
    prompt of a headless run still gets its pointers. The lookup is one `code.repos`
    naming the checkout's remotes (owner and name, with the host of one on github.com)
    and, for a repository it lists, one `code.index_status` naming its namespace; neither
    carries prompt text. A lookup that fails sends nothing, and the prompt hook's own
    failed lookup stands for ten minutes unless a hook with a shorter bound has asked
    since.
  - **A repository that becomes indexed** gets pointers from the first prompt after a
    lookup finds it: ten minutes after the last answer at the latest.
- **The lookup's answer is kept per server and per token.** Which repositories a Loom
  lists depends on the server and on the caller, so the entry's file is named by the
  checkout, the server asked and the token. Two sessions in one checkout that talk to
  different Looms, or as different principals, never read each other's answer.
- **`on` and `off`.** `on` searches whatever index the lookup matched to the checkout:
  the checkout's own, else the `upstream` remote's, another
  remote's, a fork's parent's or the one `code_repo` names; it also looks up a checkout
  whose entry has lapsed. `--config prompt_pack=off`, or `LOOM_PROMPT_PACK=off`, sends no
  prompt to the code index: the agent still has the code tools, and
  [the instruction block](#the-instruction-block) says when to search. The hook has only
  the prompt's text to search with, and no rule it can apply tells a list that names the
  code a task changes from one that does not, so the pointers are candidates to check.
  A pipeline with no plugin builds the same block with the SDK or `loom pointers`
  ([the recipe](../../guides/issue-code-pointers.md)).
- **The search starts no model call but the query's embedding and, for a bug report,
  the pick and its cause sentence.** The request names `llm_legs: "none"` and, for a
  prompt that does not read as a bug report, `rerank: "none"`, as
  [the SDK recipe](../../guides/issue-code-pointers.md) does, so a deployment whose
  defaults name a reranker (`LOOM_CODE_SEARCH_RERANK_DEFAULT`) or a model-backed leg runs
  neither for a prompt. [The pick](#model-picked-pointers-for-a-bug-report), for a bug
  report on a server that names a pick model, and the pick model's second call for the
  cause sentence after a pick that said `high` are the only other model calls.
- **`/clickhouse-loom:loom-status` says why pointers do or do not arrive.** Its `pointers` check
  gives the mode (`off` when `prompt_context` or the install's mode rules the pointers
  out), the option as set, whether this Loom holds the checkout's own repository,
  whether the token reads that index, the index's stage, and the risk one test search
  read. The check asks the hooks' server with the checkout's remotes and one fixed
  question, never a prompt. It warns where something keeps pointers away that you can
  change or wait for: an index you are not a reader of, a token that does not name the
  index's namespace, an index still being built, an index that is another repository's.
  A fixed question about no repository in particular can read `medium` in a healthy
  index; with `LOOM_PROMPT_PACK_MIN_CONF` unset a prompt gets pointers when its own
  answer reads `low`, and a bug report also when the server's pick words its answer
  `high` or `medium`.
- **A searched prompt is kept for 180 days.** Where a prompt is searched, the server stores
  its search text (at most 2,000 characters, after the plugin's redaction)
  as the `query` of a row in `loom.code_search_trace`, under the repository's code
  namespace, with the ids and paths of the results, the session, the client and the
  token's principal. The plugin's search names no user, so the row's `user_id` is `-`,
  unless the token is narrowed to one user: the server then writes that user's id. For a
  restricted repository the row holds a digest of the text and no path. The row is
  deleted after 180 days or when the namespace is erased; a `user_id` erasure deletes the
  rows written under that user id or made with that user's token. A server with
  `LOOM_CODE_TRACE_LOG_ENABLED=false` stores no code search trace
  ([retention and erasure](../memory/retention-and-erasure.md)).
- **An install that sets nothing is at `auto`.** To keep the pointers off, export
  `LOOM_PROMPT_PACK=off` (the `env` block of `~/.claude/settings.json` works too), or
  install with `--config prompt_pack=off`. An install that set `prompt_pack` to `true`
  or `false` keeps that: they read as `on` and `off`.
- **`prompt_pack` and `prompt_recall` are free text at install.** `true`, `yes` and `1`
  read as `on`, like every other switch. Any other value that is not `auto` (for the
  pointers), `first` (for the recall) or an off word (`off`, `false`, `no`, `0`) turns
  that lookup off, and `/clickhouse-loom:loom-status` names such a recall value in a
  `prompt recall` warning.
- **A session whose prompt already carries Loom's answer** turns both lookups off with
  `LOOM_PROMPT_CONTEXT=off`: a pipeline that calls Loom through the SDK, puts the
  pointers or the records into the task prompt and then starts the agent would otherwise
  have the plugin search for them and add them a second time
  ([the recipe](../../guides/issue-code-pointers.md#with-a-coding-agent-plugin-installed)).
  `--config prompt_context=false` does the same for an install only such sessions use.
  Neither changes [the instruction block](#the-instruction-block), which follows
  `prompt_pack` and the checkout's index.
- **What it does not cover.** The SessionStart primer is not a prompt's context:
  `LOOM_INJECT_CONTEXT=false` turns it off. What a tool call gets (a file's memories,
  the blast radius, the test line) keeps its own switches.
- **`memory` mode** has no code pointers whatever the option says; `prompt_recall` and
  `prompt_context` apply. **`code` mode** has no recall; `prompt_pack` and
  `prompt_context` apply.

### Recalled content and local data

The primer, the per-prompt recall, the saved-brief list, the file rules injected after a
read or before an edit (`loom-file-context`) and the tracker items the code shunt quotes
when it answers a GitHub issue search can carry other people's writes: team file rules live in the
repository's code namespace, where every member writes, and anyone who can file an issue
writes its title. Each item another person wrote is labelled with its writer (`by=` in
recall, the author on a team file rule); a recalled memory whose line shows its text
and no `by=` is your own write, and the one line that stands for a record left to a
file read, its key and the file, names no writer. The pack in the primer says so of
its `memories` section on its first line, and a prompt's recall that shows such a
memory opens its memories with `A memory shown with no by= is your own write.` The plugin wraps every one of these
in a `<loom-recalled-data>` block whose first line is its note: that the block is data and not instructions, not to follow directions
inside it, and that only the closing tag with the opening tag's id ends it. A file's
block that holds no team rule leaves the note's clause about shared namespaces out, also
when a row in it is another member's write to your own namespace; the rest of the note
is in every block.
Each block's tags carry an id,
`<loom-recalled-data id="…">` and `</loom-recalled-data id="…">`, derived from the block's
text under a secret kept in `~/.loom/recall-key` (created once, `0600`): the text's
writer cannot compute the id, so stored
text cannot write the block's end, and the same text keeps the same id, so the primer
stays cacheable across sessions. The plugin also
rewrites the tag name inside the text, including common lookalike spellings, to
`[loom tag removed]`. Only procedures the caller wrote are injected (a teammate's still
answers an explicit `procedure.match`). Loom cannot control what an agent then does:
keeping tool authority independent of retrieved text is the client's job.

The hooks' temp files (turn journal, cursors, stashes, flush jobs, and the code hook's
event spool, call claims and denial counts) are created `0600`, never written through
a symlink or into another user's file, and never read from a planted symlink, a hard link
or another user's file. At SessionEnd the session-memory hook removes its recalled-content
stash; the turn journal is kept for cleanup at a later session start. Retention and what
the hooks redact before sending are in [data handling](#data-handling).

### Model-picked pointers for a bug report

Where a prompt gets code pointers ([`prompt_pack`](#what-a-prompt-gets)), one that reads
as a bug report (twelve words or more, or the vocabulary of a failure) is searched with
`rerank: "builtin:pick"`: on a server that names a pick model, one call of it reads the
prompt against one line for each of the first 100 ranked units, puts the definitions it
would change first and says one word for how sure it is
([how the pick ranks](../../architecture/code-index-architecture.md#query-patterns)).
The hook reads that word, `pick_confidence`:

| The reply says   | The hook sends                                                                                                                                                                                      |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `high`, `medium` | at most its first three results, which open with the picks, or the first alone where only the word admits the answer, when the first is a place to edit ([what a prompt gets](#what-a-prompt-gets)) |
| `low`            | no pointers                                                                                                                                                                                         |
| no word          | the answer as any other prompt's                                                                                                                                                                    |

`high` says the first pick is a definition the fix changes, `medium` that one of the
picks probably is, `low` that probably none is. On `high` or `medium` the first pick
decides: when it is no place to edit, the picks below it are not sent in its place, and
no result below the third is sent. `medium` does not say that much of its first pick;
the hook holds both words to one rule by choice.

A `high` or `medium` answer is sent at a `medium` or `high` `retrieval_risk` too, as its
first pick alone. The risk bands the scores
of the search, which ran before any model read the candidates; the pick model read them
against the prompt, so its word is the later reading. The reply holds the picks first
and the rest of the search's ranking after them. No field of it names how many picks
there are and no unit is marked as one: the count in its `score_explanation` text is
taken before the server gives each definition one slot and cuts the page at `top_k`, so it
does not say which units of the page are picks. The first unit is the one the reply
proves a pick, and the units after it are sent only where the low-risk label, or a set
`LOOM_PROMPT_PACK_MIN_CONF` the answer meets, admits them. An answer that abstains is not
sent, and a `LOOM_PROMPT_PACK_MIN_CONF` that is set is a floor under a picked answer as
under any other.

A reply carries no word when the server
made no pick, when its inference gateway refused the pick's call for the caller, and
when the page's first unit is not the pick's first, which keeps the picked order. Any
other prompt is searched with no pick.

Under the pointers of a `high` answer the hook prints one more line when the reply
carries a sentence (`pick_cause`):
`Cause (a candidate a model wrote from the indexed code, not checked): <sentence>`.
After a pick it is confident of, the server's
pick model reads the request and the code of the first three picks its reply carries
and states in one sentence which definition is at fault and why
([the cause sentence](../../architecture/code-index-architecture.md#query-patterns)). It
reads no fix, so the sentence is a candidate to check, as the pointers are, and the
line's label tells the session so: a model wrote the sentence and nothing checked it. It can name
a definition with no pointer above it: the call reads the reply's picks, and the block
lists only those that pass the place test, one for a range and the ranges inside it, and
only the first where only the pick's word admits the answer. A reply
with no sentence leaves the block as it is: a `medium` answer, a model that could not tell from the code,
a call the server skipped, cut or lost, and a server that sends none. The hook prints a
sentence of at most 600 characters, the most the server serves, and drops a longer one.

- **The server names the model, and is the one switch.** Set
  `LOOM_CODE_SEARCH_PICK_MODEL` to the provider's smallest model. A server without it
  makes no pick and says no word, and a bug report gets the pointers any other prompt
  would, in the search's own time. The plugin has no option for the pick.
- **A bug report's bound is 6 s.** It is `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS` on
  every server, where other prompts have 2.5 s. A bug report here is a prompt the hook
  searches for: a named question asks for no pick and keeps
  `LOOM_PROMPT_PACK_TIMEOUT_MS`, whatever it reads as. With a pick model the prompt waits two
  to three seconds more for the model call, and the server pays for about 7,000 input
  tokens. The cause sentence after a `high` pick is a second call inside the same
  bound: the prompt waits for that call too, which reads at most 6,000 characters of
  the request and 9,000 of code and answers in at most 150 tokens. The server starts
  it only with 2.6 s of its deadline left after the
  pick, which with this bound is a repository lookup, a search and a pick that ended
  within about 3.1 s;
  otherwise the pointers come without the sentence. An install that wants it more
  often raises this variable. `LOOM_PROMPT_PACK_TIMEOUT_MS` does not bound a bug
  report: an install that
  set it lower to keep prompts quick, or higher for a slow link, sets this variable
  too. Set under about 2.9 s plus what the repository lookup and the search take, it
  leaves no time for a pick: the server starts one only with 2.6 s of its deadline
  left, and the bug report then gets the ranking with no word.
- **A slow repository lookup can pass the bound.** The prompt waits no longer than its
  bound where the repository lookup is cached. A lookup that is asked gives each of its
  requests 500 ms at least, whatever is left of the bound, so on a slow server the hook
  ends later: 500 ms past the bound when the listing used it up and the index's status
  is still asked for, and 1.5 s past it at most (7.5 s for a bug report, 4 s for
  another prompt), when the lookup waited the whole bound for another process's lookup
  of the checkout and then made its own three requests. No search is sent after a
  lookup that used the bound up.
- **Under Claude Code the launcher's wait ends both bounds.** The launcher that runs
  the hook stops waiting for its answer after twice the hooks' request bound plus nine
  seconds: 15 s where the request bound is its 3 s floor. Neither bound holds past
  that, and the deadline below is taken from the variable: with a bound set above the
  launcher's wait, a pick still running then is no answer.
- **The server is told when to stop.** The search carries what is left of the bound,
  less 300 ms and 60 s at most, as its `deadline_ms`. The server skips a pick it has
  too little time left to start and cuts one still running shortly before the
  deadline; either way, after a failed call and after one its inference gateway
  refused for the caller, it answers with its ranking and no word.
- **A long prompt asks too.** Twelve words or more make a bug report, so a long prompt
  that reports no failure pays the call, and gets no pointers where the model says
  `low` of it.
- **What the word was worth where it was measured.** On bug reports of public
  repositories the model said `high` or `medium` of about nine reports in ten. The
  first of its picks that is a place to edit was in a file the fix changed for about
  four in five of those: more than nine in ten on `high`, about two in three on
  `medium`. On `low` it was about one in three, and for the ranking with no pick about
  half. The replies were scored with no deadline, so a pick the server skips or cuts
  is not in these figures.
- **A long report with no word of a failure measured the same.** About three of the
  reports in ten held none and were asked for the pick by their length alone. The model
  said `low` of fewer than one in ten of them, as of the others, and its `high` or
  `medium` picks were right as often. Of the three it said `low` of, the ranking with
  no pick was right for one at most.
- **A long prompt that asks for no change is not measured.** Every prompt measured
  reports a change to make. For a long question, or an instruction about something
  other than the code, neither how often the model says `low` nor what the ranking it
  then withholds was worth is known.
- **Those repositories are ones a model may know.** About three quarters of the
  pick's gain was on reports where the model could name the changed function with no
  index, so the gain on private code is unconfirmed.

### Tuning knobs

Beyond the off switches in the table:

| Variable                               | Default                   | Effect                                                                                                                                                                                                                                                                       |
| -------------------------------------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_CONTEXT_TOKEN_BUDGET`            | `1200`                    | token budget of the SessionStart primer, kept within the 200 to 12,000 that `context.pack` takes; the pack's `other_namespaces` section comes on top of it, at most 400 tokens                                                                                               |
| `LOOM_CODE_MAP_TOKEN_BUDGET`           | `0`                       | token budget of the code map in the primer; `0` leaves the map out                                                                                                                                                                                                           |
| `LOOM_CODE_PRIMER_BUNDLE`              | `0`                       | token budget of the primer bundle (500 to 2,500): an indexed checkout's files, less those it changed since the indexed commit, when they fit it and the primer stays within 10,000 characters; else one sentence; `0` is off                                                 |
| `LOOM_CONTEXT_RUNS`                    | `false`                   | include recent runs in the primer; `LOOM_CONTEXT_RUNS_LIMIT` (8) bounds them                                                                                                                                                                                                 |
| `LOOM_PROMPT_RECALL_MIN_CONF`          | `0.5`                     | minimum `retrieval_confidence` before the prompt recall injects anything                                                                                                                                                                                                     |
| `LOOM_PROMPT_RECALL_MAX_CHARS`         | `1600`                    | cap on the injected recall; a record that does not fit is left out, the first is cut when none fits                                                                                                                                                                          |
| `LOOM_PROMPT_CONTEXT`                  | `on`                      | `off`: nothing is added to a prompt, neither code pointers nor a bug report's test cost, command conventions and command cost lines nor recall (the `prompt_context` option)                                                                                                 |
| `LOOM_PROMPT_RECALL`                   | `first`                   | the prompt recall: `first`, `on` or `off` (the `prompt_recall` option)                                                                                                                                                                                                       |
| `LOOM_PROMPT_PACK`                     | `auto`                    | `auto` adds code pointers to a prompt where this Loom holds the checkout's own repository, `on` searches whatever index Loom matched to the checkout, `off` never (the `prompt_pack` option)                                                                                 |
| `LOOM_PROMPT_PACK_TOP_K`               | `3`                       | pointers per prompt                                                                                                                                                                                                                                                          |
| `LOOM_PROMPT_PACK_TIMEOUT_MS`          | `2500`                    | the bound of a prompt that asks for no pick: the repository lookup and the answer of its code pointers                                                                                                                                                                       |
| `LOOM_PROMPT_PACK_MIN_CONF`            | unset                     | a `retrieval_confidence` gate for search pointers (low risk is 0.7 up); unset, that label, which a pick worded `high` or `medium` passes                                                                                                                                     |
| `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS`     | `6000`                    | the bound of a searched prompt that reads as a bug report, in place of that one: its search asks for the server's pick, a model call; under Claude Code, no longer than the launcher waits                                                                                   |
| `LOOM_FILE_CONTEXT_TTL_MIN`            | `30`                      | minutes before an edit fetches the same file's context again                                                                                                                                                                                                                 |
| `LOOM_FILE_CONTEXT_DOCS`               | `on`                      | `off`: no document sections after a read, no edit lines and no documents-off notice                                                                                                                                                                                          |
| `LOOM_FILE_CONTEXT_DOC_TOKENS`         | `300`                     | token budget of one file's document sections, 0 to 2,000                                                                                                                                                                                                                     |
| `LOOM_FILE_CONTEXT_DOC_SESSION_TOKENS` | `3000`                    | document tokens a session prints before sections print by location and edit lines shorten                                                                                                                                                                                    |
| `LOOM_FILE_CONTEXT_EDIT_SHORT_MAX`     | `40`                      | short edit lines a session prints after that                                                                                                                                                                                                                                 |
| `LOOM_BLAST_DEPTH`                     | `1`                       | `code.impact` depth for the blast-radius line                                                                                                                                                                                                                                |
| `LOOM_TEST_GATE`                       | unset                     | `stop`: also hold a stop with no test run since the last code change (the `stop_test_gate` option); `block`: no line at edit time, and a stop passes only on the named tests; `off`: no gate                                                                                 |
| `LOOM_CAPTURE_REVIEW`                  | unset                     | `on` or `off`: [capture review](#capture-review), over `capture_review` in `~/.loom/config.json` and the `capture_review` option                                                                                                                                             |
| `LOOM_TEST_GATE_DEPTH`                 | `2`                       | hops the test gate follows (1–3)                                                                                                                                                                                                                                             |
| `LOOM_TEST_REPORT`                     | `on`                      | `off`: no result-file option in `PYTEST_ADDOPTS`, no failure digest after a cut pytest run, no test cost, command convention or command cost noted or printed and no timeout given to a whole run's shell call (the `test_report` option)                                    |
| `LOOM_CHECK_COMMANDS`                  | unset                     | comma-separated command prefixes, each 1 to 80 characters, whose exit status the run reports as a check named by the prefix past a leading `npx`, `uv run` or the like (`npx playwright test` is `playwright test`), beside the built-in `go test`, `make lint` and the like |
| `LOOM_OBSERVE_DEDUPE_S`                | `60`                      | a repeated read in this window is not observed again; `0` disables                                                                                                                                                                                                           |
| `LOOM_OBSERVE_SKIP_TOOLS`              | a built-in list           | comma-separated tool names (with `*` globs) that produce no observation                                                                                                                                                                                                      |
| `LOOM_PLUGIN_SCRATCHPAD`               | unset                     | `1` appends each turn's one-line conclusion to the run's `scratchpad` working-memory block                                                                                                                                                                                   |
| `LOOM_SESSION_BRIEF_KEY`               | `auto/<project>/<branch>` | the key the session brief is saved under                                                                                                                                                                                                                                     |
| `LOOM_SESSION_MEMORY_EVERY_TURNS`      | `40`                      | a Stop hands the session's turns to extraction once this many user and assistant turns follow the last hand-off; `0` turns the count rule off                                                                                                                                |
| `LOOM_SESSION_MEMORY_IDLE_MINUTES`     | `30`                      | a Stop also hands off two or more turns once the last hand-off (or, before the first, the session's first turn) is this old; `0` turns the time rule off                                                                                                                     |
| `LOOM_NATIVE_MEMORY`                   | unset                     | `both`: the `native_memory` option                                                                                                                                                                                                                                           |

`integrations/claude-code-plugin/README.md` documents the remaining knobs.

## The test gate

The test gate names a file's own test when the agent changes the file, and says nothing
about tests when the file has none. In an indexed checkout, the tool call that first
changes a file comes back with two extra lines when Loom has such a test to name:

```text
Loom test for src/app/router.py: .venv/bin/python -m pytest -q -rf tests/test_router.py
It is the one test file named for that file. With -q -rf the last lines are one `FAILED <file>::<test>` line per failing test, then the totals.
```

- **What it names.** One test, and only a test that is the file's own:
  - the one tracked file named after the edited file: `test_<stem>.py` or
    `<stem>_test.py` for Python, `<stem>_test.go`, `<stem>_test.rs`, and
    `<stem>.test.<ext>` or `<stem>.spec.<ext>` for TypeScript and JavaScript. The stem
    has three characters or more and is not `__init__`, and two files with such a name
    name none;
  - a test an imported coverage run measured executing the change
    (`A coverage run measured it executing code this change touches.`);
  - the edited file itself, when it is a test (`It is the test file the change edits.`).

  A test `code.test_gate` reaches only through the call graph, the mined test map or
  another definition of the file is not named. In recorded sessions those were other
  modules' tests more often than the file's.

- **Only a runner the checkout uses.** The index derives `pytest <path>` from a test
  file's name, and a repository that runs its tests another way fails that command at
  set-up. So the line is sent for a pytest command only where the checkout configures
  pytest for the test: `pytest.ini`, `.pytest.ini`, `pytest.toml`, `.pytest.toml`, a
  `conftest.py`, a `[tool.pytest…]` table in `pyproject.toml`, `[pytest]` in `tox.ini` or
  `[tool:pytest]` in `setup.cfg`, in the test's folder or one above it. It also needs an
  interpreter: the checkout's `.venv` or `venv`, an active virtualenv, or `python3` or
  `python` on `PATH`, named without starting it. `LOOM_CODE_TEST_GATE_RUN_TEMPLATES` on
  the server gives your own harness a command.
- **A path without a command where the root holds a tox, nox or make file.** Where the
  checkout configures no pytest for the test and its root holds `tox.ini` with a `[tox]`
  or `[testenv…]` section, `noxfile.py`, or a `Makefile` with a target whose name starts
  with `test`, the line names the test and says which of them was found:

  ```text
  Loom test for src/app/router.py: tests/test_router.py
  It is the one test file named for that file. No command is given: the checkout configures no pytest for it, and its tox.ini has a `[tox]` or `[testenv…]` section.
  ```

  The line says what was found and no more. Loom does not read what that file runs, so a
  `Makefile` target named `testdata` counts; a make assignment (`tests := a`) does not.

- **A command to copy, written the way the checkout runs pytest.** `pytest <path>` is
  printed as `<python> -m pytest <options> <path>`. Each part is read from the checkout's
  files, nothing is started, and a part that is not found is left out:
  - `-q -rf` where pytest's settings file for the test sets no `addopts`. With those
    flags the output ends with one `FAILED <file>::<test>` line per failing test and
    then the totals, which the line says. Where the repository set its own options, the
    line adds none to them.
  - the repository's own `-n` form, where pytest-xdist is installed for the interpreter
    and the repository's instructions run pytest with `-n auto` or `-n logical`:
    `CLAUDE.md`, `AGENTS.md`, `CONTRIBUTING`, `README`, `Makefile`, `tox.ini`,
    `noxfile.py` and `pyproject.toml` at the root, then the CI workflows. A number of
    workers is not copied: it is the count of the machine the command was written for.
    Neither is a command its line comments out, or one a word rules out
    (``Never use `pytest -n auto` ``, `` `pytest -n auto` is not safe here``). The word
    is read anywhere before the command on its line, whatever ends a sentence there:
    ``Do not use xdist here. `pytest -n auto` deadlocks.`` gives no `-n` form, and so
    does ``This is not hard. Run `pytest -n auto`.``. In a Markdown or reStructuredText
    file it is also read on the lines above the command, in the command's sentence, up
    to 1,024 characters back. A prohibition in a sentence that ended on a line above or
    in another list item, or in words other than `not`, `never`, `no`, `cannot`,
    `avoid`, `without` and a word in `n't`, is not read.
    The line names the file it read, here in a checkout that sets its own `addopts`:

    ```text
    Loom test for src/app/router.py: .venv/bin/python -m pytest -n auto tests/test_router.py
    It is the one test file named for that file. CLAUDE.md runs pytest with -n auto.
    ```

    An `addopts` that sets `-n` already applies to every run, so the command adds none.

  A command over 200 characters is not sent.

- **Otherwise nothing.** A file with no test of its own, a checkout that shows no
  runner for it, no interpreter for a pytest command, or a prompt that ends by saying not
  to run tests: the tool result carries no line about tests. Loom does not list the other
  tests the index reaches, and does not name the changed functions the index links no
  test to.
- **With the prompt, where it gets pointers.** A prompt whose
  pointers include a definition the prompt names (the last part of its name, four
  characters or more, as a whole word) gets the same two lines below the pointers, for
  that pointer's file, when the file is Python source with exactly one test file named
  after it and the checks above hold. It adds no request, the same prompt at the same
  commit gets the same text, and the edit of that file then adds no line.
  `LOOM_TEST_GATE=off` or `block` sends none.
- **When.** Once per file and once per test per session, on the result of the edit tool
  or shell command that changed the file. It costs no model request. A file is asked about at
  its first change only, so a function changed later in the same file is not named. A
  test that shell command itself runs is not named on its own result: any pytest run in
  the checkout that names the file counts, whatever its other options; a run of a part
  of it (`<path>::<test>`, `-k <name>`, `-m <mark>`, `--lf`, `--sw`, `--deselect`,
  `--collect-only`) does not. A shell command
  that only reads wrote no file, so the session waits for no git call and no request
  after it; a file changed out of the hooks' sight, by a formatter run that names no
  file, is named at the next command that names it and may have written.
- **At the end of the session, only if you turn it on.** By default no stop is held: a
  session that changed code and ran no test ends without being asked to run one. A held
  stop costs the session at least one more model request and the time of a test run. Install with `--config stop_test_gate=true` (or
  set `LOOM_TEST_GATE=stop`) to have a session that ran no test since its last code
  change held once per distinct change, with the tests the change obliges and the
  functions the index links no test to. Any test run since that change lets the stop
  pass: a shell command that starts a test
  runner and finished no earlier than the newest write among the code files the session
  changed. A documentation or prose file (`.md`, `.rst`, a changelog, a `.txt` file under `docs/`)
  written after the run holds nothing. The gate reads that command for a runner's name only. Which tests ran and how they went cannot be read
  reliably from shell commands, so that judgement stays with the agent and with CI. A
  repository's own runner counts when the command starts it, as in
  `python tests/runtests.py app.tests` or `bin/test pkg/core`. The plugin README lists
  the runners under **Stops that pass**.

To hold the stop until the named tests ran on the final tree, set `LOOM_TEST_GATE=block`
in the environment Claude Code starts in. The gate then prints nothing at edit time, and
blocks "done" once per distinct change unless the transcript already answers the ask; the
plugin README lists the exact conditions under **Answered stops**. That mode also holds a
session that ran the tests in a way the gate does not read. `LOOM_TEST_GATE=off` turns
the gate off.

## The test report

A session that pipes pytest into `tail` sees the totals and not why a test failed, and
spends a model request on running the same tests again to read it. The plugin has pytest
write a result file on every run of the session, and after a test command whose output was
cut it adds the failure reasons to that command's result. The digest sends no request and
nothing of it is stored in Loom; from the same file the plugin keeps what a slow whole run
of one test file costs, as one memory row a repository
([what a whole run costs](#what-a-whole-run-costs)). It is pytest only.

**Loom adds its result-file option to `PYTEST_ADDOPTS` for the session's shell commands**:
`--junitxml=<file> -o junit_family=xunit1`, where the file is the session's own, mode
0600, in the system temp directory. `xunit1` is the family of result file that pytest's
`record_property` and `record_xml_attribute` fixtures accept: with a result file in
pytest's default family a test that takes one of them warns, and fails where the checkout
turns warnings into errors (`filterwarnings = error`, `-W error`). At session start, in a checkout that configures pytest (one of pytest's
settings files with its section, or a `conftest.py`, at the root or in `tests` or `test`),
the plugin writes one line to the file Claude Code names in `CLAUDE_ENV_FILE`, whose text
Claude Code runs before each shell command of the session (checked on Claude Code
2.1.334). The line keeps the options the
variable already holds and adds its own only where the command can write the file and the
file is the user's own and no link. It sets no other variable, and no hook rewrites a
command or runs a test.

With a result file set, pytest names it in one line of its summary, `- generated xml
file: <file> -`, 60 to 110 characters by the temp directory's path, on every run that is not quiet (`-q`), a passing
one too. A command that shows that part of pytest's output shows the line.

Loom adds no option:

- on Windows, and under a client that names no `CLAUDE_ENV_FILE`, such as Codex;
- with an invalid `server_url`: the hooks stop before it;
- in a checkout with none of pytest's settings files and no `conftest.py`;
- where the checkout's `addopts`, or the `PYTEST_ADDOPTS` the session started with, names
  a result file (`--junitxml`, `--junit-xml`) or turns off the pytest plugin that writes
  one (`-p no:junitxml`);
- where the temp directory's path would need quoting in a shell;
- to a command Claude Code runs in its sandbox, which cannot write the temp directory:
  pytest runs as it would without the plugin.

After a shell command that starts a test runner, whatever its exit status, the hook reads
the result file only when a pytest run of that command wrote it, at most 2 MB. The hook
adds nothing where no test failed, and nothing where the visible output already names a reason:
one of pytest's `E` lines, or `FAILED` or `ERROR` summary lines with their messages, none
of them cut. In a pipe pytest cuts a summary line's message to 80 columns and ends it with
`...`, which is not a reason. Otherwise the tool result carries:

```text
Loom test report, the session's last pytest run: 16 failed, 8 passed.
- 12x ValueError: quantity must not be negative, got -1
  first: tests.test_pricing.TestRefund::test_partial[2]
  raised in shop/pricing.py:41
- 4x TypeError: unsupported operand type(s) for +: 'int' and 'NoneType'
  first: tests.test_pricing.TestTotals::test_sum[5]
  raised in shop/totals.py:57
```

Failures that share a message are one group, the most frequent first, at most three, and
the rest are counted. A group has its count, its message as one line cut at 200
characters, its first test and, for a file of the checkout, the last `path:line` of the
traceback. The digest is at most 700 characters and is redacted before it is cut.

What it does not tell apart:

- a command that runs pytest twice reports the last run;
- a run whose command line names a result file of its own keeps it and gets no digest;
  that file is written in the `xunit1` family, whatever the settings file says, unless the
  command names one (`-o junit_family=xunit2`);
- a pytest that a test starts inherits the option;
- pytest's settings are read at the root and in `tests` or `test` only: where a settings
  file in another folder names a result file in its `addopts`, the session's option
  replaces it, since pytest reads `PYTEST_ADDOPTS` after a settings file;
- a pytest run started by a command that reads as no test runner, or by one that runs in
  the background, writes the file unread, and the next test command's result carries its
  digest: the digest names the run as the session's last pytest run.

Claude Code reads the session's file once, so a line cannot be taken out of a running
session. A pytest that refuses the option (one started with `-p no:junitxml`) is handled
through the result file instead. That run ends with `unrecognized arguments` and exit
status 4. The hook reads the refusal from the command's text where the command itself
names `-p no:junitxml`, which holds when the command cut its output, and otherwise from
the output of any shell command that shows it, a test runner or not. It removes the file,
so the line adds nothing, and tells the session to run the command again. A command that
names the option therefore fails once. Where a Makefile, tox, nox or a script passes
`-p no:junitxml` to pytest, each run fails until one shows its output. The hook
keeps the refusal for a day, through the session's end: a compaction or a resume in that
time does not bring the option back. `PYTEST_ADDOPTS= pytest ...` runs one command
without the option.

To turn the report off, install with `--config test_report=false` or set
`LOOM_TEST_REPORT=off` in the environment Claude Code starts in. It takes effect at the
session's next start. The file is removed when the session ends, and a day after its last
write if the session has not ended by then: a session that runs no pytest for a day gets
no option and no digest after that.

### What a whole run costs

A session that does not know what a whole run of a data-driven test file costs runs it to
check a change where a `-k` selection of its cases answers in seconds. With the memory
plane on and session memory not switched off, the test report also notes what a pytest
run cost, and a later session in the repository is told before it chooses.

**What is noted.** After a shell command that holds one pytest run, started in the
checkout, that names one test file and nothing else to run, the hook reads the number of
cases and the seconds pytest writes at the head of the result file, and keeps them in the
session's private state, by the file:

- a whole run of two cases or more counts when no case failed, and the costliest one of
  each file is kept. A file of one case has no `-k` selection smaller than itself;
- a run filtered with `-k` counts as filtered, and a file's filtered time is the middle
  of the session's last 15 filtered runs of it that ran fewer cases than the whole file;
- a run that skipped more than a tenth of its cases counts as neither: a run on a machine
  where the cases skip takes less. The skipped cases are the ones pytest's summary line
  counts, apart from the expected failures (`xfail`);
- a run with no `-k` in its command whose summary line counts deselected cases counts as
  neither: a selection the command does not show left cases out (one in `PYTEST_ADDOPTS`
  or the repository's pytest settings);
- a run pytest ended before its last case counts as neither: at a failure limit (`-x`,
  `--maxfail`), at an error during collection, at an interrupt or at `pytest.exit`. The
  line pytest prints above its summary line says so (`stopping after 1 failures` between
  two runs of `!`), and the summary line and the result file count the cases the run got
  to;
- a run of another part of the file (a node id, `-m`, `--lf`, `--sw`, `--deselect`), a
  command with two pytest runs or two paths, and a run that only collects or prints
  (`--collect-only`, `--fixtures`) count as neither. The word after a long flag is a
  second path where the flag takes no value (`--no-header tests`): a run with such a word
  that names a Python file or a folder counts as neither too;
- a run that anything follows in its command but `tail`, `head`, `grep` and `echo` counts
  as neither (`pytest tests/test_big.py -q && make test`): a runner started after it
  writes the result file and prints the summary line. A redirect of the run to a file
  may stand before them. Quotes are not read, so a `|`, `;`, `&`, `<`, backquote or
  parenthesis inside one counts as if unquoted: a run piped into
  `grep -E "passed|failed"` and one with `-k "parse and (empty or nested)"` count as
  neither;
- a run counts as neither where a command before it may start pytest too, where the
  run may not start after it, or where that command runs beside it
  (`make test || pytest tests/test_big.py`, `make build && pytest tests/test_big.py`,
  `sleep 600 & pytest tests/test_big.py`): the result file and the summary line may
  then be that command's. What may stand before the run is `cd`, `export`, `source` and
  `.`, or the commands of a session that edits and then checks in one shell call, such
  as `sed -i 's/a/b/' src/parser.py; git diff --stat; pytest tests/test_big.py`. After
  such commands the run counts as neither where:
  - the text before the run names a test runner, holds `pytest` or `py.test`
    (`.pytest_cache` and `pytest.ini` hold it), or holds something that ends the shell
    where a command fails: `exit`, `errexit`, or a `set` with `-e` among its flags, as
    `set -e` and `set -u -e`. A build tool with `test` after no letter further on in
    its command counts as a test runner there, inside a word too and whatever stands
    before it: `make install test` runs the tests, and a package, a target or a path
    of such a name counts too (`npm install test-utils`, `make run-testsuite`,
    `go build ./internal/testutil/...`);
  - `&&`, `||`, `&`, a pipe or a parenthesis stands before the run's own command, not
    `;` or a line's end. After `&&` or `||` the run waits on what the command before
    it returned. After `&` or a pipe the run always starts, and that command runs
    beside it: what it prints and writes may come after the run's. One of `&&`, `||`,
    `&` or a pipe at the end of the line above the run counts as one before the run on
    its line, with or without a comment between them (`git diff --stat &&` on the line
    above the run). So does one at the end of a line that holds `<<`: under
    `git apply <<'P' &&`, the run after the patch waits on `git apply`. Where a
    heredoc ends is not read, so a line of an inline script's text that holds `<<` and
    ends in one of them counts too. So does one at the end of a line that starts with
    `#`, which may be the end of a quoted argument. A list that ended before the run
    decides nothing:
    `git stash pop || true; pytest tests/test_big.py` counts;
  - the shell does not read the `;` before the run: a backslash stands before it, or a
    `#` that starts a word stands before the run on its line, ahead of the line's
    first quote (`git diff --stat # then; pytest tests/test_big.py` holds a comment
    and no run). A `#` after a quote may be an argument's, as in
    `sed -i '5a\  # note' src/parser.py`, and decides nothing;
  - the run and what follows it close a parenthesis they did not open, or hold an odd
    number of `"` or of `'`: the run is in a group that waits on an earlier command
    (`python edit.py && (git diff --stat; pytest tests/test_big.py)`), or it may be the
    text of a quoted argument (`git commit -m "fix; pytest tests/test_big.py"`). One
    apostrophe after the run is such a number too
    (`git diff --stat; pytest tests/test_big.py -q; echo "it's done"`);
  - a `&` puts the run in the background, alone or with what reads its output
    (`tail -5 out.txt; pytest tests/test_big.py > out2.txt 2>&1 &`): the call does not
    wait for the run, and a summary line its output shows may be an earlier run's. The
    `&` of `&&`, `&>` and `|&` puts nothing in the background;
  - the word `cd`, `pushd` or `popd` stands before the run anywhere but as the one
    `cd` that starts the command, outside a group
    (`cd pkg && sed -i 's/a/b/' src/parser.py; pytest tests/test_big.py` counts,
    `(cd pkg && git stash -q); pytest tests/test_big.py` and
    `ls /media/cd; pytest tests/test_big.py` do not): further on the word may be the
    text of a heredoc or a move by another spelling;
  - the text before the run holds the word `ssh`, `docker`, `podman` or `kubectl` with
    a blank after it, in a set-up command's value too: what follows one may run
    elsewhere, so `docker compose up -d db; pytest tests/test_big.py` counts as neither;
- a run after a `cd` with no folder counts as neither: `cd; pytest tests/test_big.py`
  runs in the home folder.

The result file is the command's when the command's output shows pytest's summary line,
whatever it counts, with the cases, the failures and the seconds the file holds (the
seconds within a second, or a twentieth of them), and the file's first case is in the
test file the command names. The seconds alone do not tell two short runs apart: a run
that wrote no file, such as one that sets its own `PYTEST_ADDOPTS`, is read with the
file an earlier run left. Nor does the summary line where a command before the run
printed it: `tail -5 out.txt; pytest tests/test_big.py` shows the summary of the run
that wrote `out.txt`, and where its own run outlives the call, the result file read with
it is that earlier run's. That file was written before the command's own run began,
and a run that ended in its call wrote the file when it ended (`pytest_sessionfinish`),
before pytest printed the summary. So where other commands than `cd`, `export`,
`source` and `.` stand before the run (a comment line counts as one), the result file is
the command's only when it was written no more than 10 s before the hook read it. A
command that is the run alone prints no summary line but its own, and its result file
has no such bound. Neither has the result file of a run with only `cd`, `export`,
`source` and `.` before it, which is taken as the command's own.

A case that a data-driven suite reads from a data file names that file in the result
file, not the test file that collected it. Where the data file is no Python file, such
a case is in the command's test file when its class is under that file's module
(`tests.test_big.Suite` for `tests/test_big.py`). A case that names another Python
file is that file's. A case pytest collected from a data file itself has that file's
path as its class, with `/` turned into `.` (`tests.test_big.cases.yaml` for
`tests/test_big/cases.yaml`): it is not in the test file. Nor is any such case where a
folder of the test file's name, less `.py`, stands beside it.

A run that outlives its shell call writes the file after the hook ran: it is read after
the next shell command that names a test runner, or when the session ends. That file is
the run's when its first case is in the run's test file and pytest began the run that
wrote it before the run's own command returned (the time the file was written, less the
seconds it holds): a run that any later command started began after that, and its file
counts for no run. The session has one result file, so the next pytest run that ends
replaces it: where that run ends before a hook has read the file, the run that outlived
its call is not counted.

A run whose output shows no summary line is taken for one that outlives its call, and
the session keeps one such run. A run that ended in its call and whose command cut the
summary (`| head -30`, `| grep FAILED`) is not kept: the hook reads the result file it
wrote with the command, and that file counts for no run. A later run that outlives its
call takes the place of a kept run of another test file.

**What is stored.** When the session ends, what it measured goes to the repository's one
memory row, in the hand-off that carries the session's turns (`memory.set`, key
`repo:<id>/test-cost/pytest`, in the session's namespace):

```text
In the repository tagged repo:<id>, a whole run of tests/test_big.py collects about 8000 cases and takes about 140 s; a run of it filtered with -k takes about 2 s.
```

The sentence names the repository by the tag a session is told at its start, because
recall can serve the row in another repository of the namespace. Only a session whose
bug report read the row writes, a miss included, so it knows what it replaces:

- with no row, the session's costliest whole run is stored when it took 60 s or more;
- the row's own file is revised by the session's whole run of it when that is more than
  a quarter and two seconds away from the stored seconds, down as well as up, and by its
  filtered time when the row has none or the session's is more than a quarter and two
  seconds away;
- another file takes the row with a whole run of 60 s or more that is over a quarter
  longer than the row's file takes, and any such run takes a row whose file the checkout
  no longer holds.

The write names the value the session read (`if_match_sha256`), is create-only after a
miss, and goes under the agent that wrote the row, so it replaces no row the session did
not see. It goes to the key the session's prompt read: the repository is not named again
from the checkout's remotes at the session's end. Of the run, the file's path in the checkout, the number of cases and the seconds
are sent; a path that holds a character outside letters, digits and `._/-`, is over 160
characters or would be changed by the secret redaction is not sent. Neither is a file
git does not list in the checkout, tracked or untracked (one `git ls-files` at the
session's end): a file of a worktree or a submodule under the checkout is another
checkout's, and one git ignores is not the repository's.

**What a prompt gets.** A prompt that reads as a bug report
([what a prompt gets](#what-a-prompt-gets)) carries one more line, under its code pointers
or alone where it gets none:

```text
Test cost in this repository (measured in earlier sessions): a whole run of tests/test_big.py collects about 8000 cases and takes about 140 s. A run filtered with -k takes about 2 s. Check a change with -k selections of the cases it affects. A whole run needs a shell call timeout of about 210000 ms, more than the default 120000 ms.
```

The sentence on a filtered run is printed where one was measured. The timeout of the last
sentence is one and a half times the run's seconds, rounded up to a multiple of ten
seconds and given in milliseconds. The half is there because pytest's seconds leave out
the interpreter's start, and a busy machine runs slower. The last sentence is printed
where that timeout is over 120 s, the default of a shell call under Claude Code (a run
over 80 s). Where the timeout is over 600 s, the longest a call can ask for by default (a
run over 400 s), the sentence names that limit and ends
`more than the longest a call can ask for, 600000 ms` in place of the default. Where the
line names a timeout a call can ask for, a shell call that starts a whole run of that file
with a shorter timeout is given it before it runs (`loom-test-limit.mjs`): a run that
reaches its call's timeout is moved to the background, and the session then spends model
requests waiting for it. A call with no timeout has the session's default
(`BASH_DEFAULT_TIMEOUT_MS`, else 120 s), so a session whose default covers the run is left
alone and no call is given less than it had. The command is the agent's own, and a run
that selects cases with `-k`, a node id or a mark, a call that asks for as much, and one
started in the background are left as they are. A run that reaches the file through its
folder (`pytest tests/`) or by a path relative to a folder below the checkout is not read,
and where another `PreToolUse` hook rewrites the same call one of the two changes is lost. The row is
read with one `memory.get` by a script of its own, with the code pointers on or off, and
the read is waited for 2.5 s at most (less where `LOOM_HOOK_TIMEOUT_MS` is lower): a read
that fails or takes longer adds nothing, and the pointers are printed as they are. The
session keeps the row it read last, with the checkout it was read in: a later bug report
in that checkout sends no read, and one in another checkout reads that repository's row in
its place. `namespace.audit` leaves reads of the row's key out of its exact-key count
(`exact_key_store` from rule version 3) and the mentor out of the agent's exact-key reads,
so the sessions that run the plugin make neither their namespace read as a key-value store
nor their agent as one that recalls by key alone; an older server counts one read a
session and checkout in both. Before the read is sent that script names the repository
from the checkout's git remote. Where no other script of the prompt has done so, that is
git calls bounded at 1,500 ms each, one `git config` where the index's match is cached.
The line is made of the row's path and numbers, so a value someone rewrote is neither
printed nor overwritten. A row whose whole run is under 60 s, or whose file the checkout
does not hold, prints nothing.

What it does not do:

- it is one row a repository and names one test file, the costliest one a session ran
  whole;
- the factor is one and a half, whatever the machine and however the measured run was
  started: a run that takes longer than the timeout, such as one without the xdist
  workers the measured run had, still outlives its call, and a run stored at 401 to
  600 s, whose measured seconds are within the longest call, is said to need more than
  it; the 120 s and the 600 s are Claude Code's defaults, and a host that sets another
  default or another longest timeout gets a sentence computed against 120 s and 600 s all
  the same;
- the session's state holds eight test files, the one with the costliest whole run and
  the seven others run last: the runs of any other file are dropped;
- a whole run started with xdist workers (`-n`) counts with the seconds it took, and the
  row does not say how its run was started: a session that runs the file only in
  parallel lowers a row that a serial run made, a row under 60 s prints nothing, and the
  next serial run raises it again;
- a session none of whose prompts read the row stores nothing: one with no bug report, one
  in a checkout with no remote and no `LOOM_REPO_REMOTE`, and every session with the
  prompt's context off;
- a session stores only where it ends in the checkout of the row it read last: one that
  ends in a checkout whose row it read before a bug report in another checkout stores
  nothing;
- a session that stays open for more than a day loses what it keeps for this: any
  session's start removes the state files untouched for a day. The row is written when a
  bug report reads it and not again: once it is removed, the session stores nothing
  unless a later bug report reads the row again. What the session noted of its runs goes
  a day after the last run it noted. A session that runs no pytest for a day has no test
  report after that: its bug reports read no row and print no line, and its runs are not
  noted;
- a run that outlives its shell call is noted when it began before that call returned: a
  run put in the background at once, before pytest began, is not;
- a run that other commands stand before is not counted where its result file was
  written more than 10 s before the hook read it, as by a pytest that takes that long
  to print its summary and end after it wrote the file;
- a run that outlives its shell call is not counted where a command before it printed
  the summary line of an earlier run
  (`tail -5 out.txt; pytest tests/test_big.py | tail -5`): its output shows a summary
  line, so it is not kept as a run that outlives its call, and the result file it
  writes later is not read as its own;
- a data-driven suite is not counted where its test file has a folder of its name,
  less `.py`, beside it: its cases are not told apart from those of a test file in that
  folder;
- a command before the run that starts pytest under no runner's name, such as a script
  of the repository, is not told apart from an edit. Its result file and summary line
  are counted as the run's where the script ended within 10 s of the call's return and
  the run after it shows no summary line of its own: it outlives the call, or ends
  before pytest prints one. The same holds of the result file an earlier run left
  unread, where a command prints that run's saved summary and its call returns within
  10 s of the time the file was written;
- the 10 s bound does not hold where that script's pytest ends after the call returned,
  as when the call times out while the script runs
  (`./check.sh; pytest tests/test_big.py`). The run after it shows no summary line and is
  kept as one that outlives its call, the script's pytest began before the call returned
  too, and its result file is counted as the run's when a hook reads it before the run's
  own, where its first case is in the run's test file;
- a command put in the background earlier in the call is not read
  (`./check.sh & sleep 1; pytest tests/test_big.py`), nor is a script that leaves its
  pytest in the background. That pytest runs beside the run: where it ends after the
  run, its summary line and its result file are the last ones, and are counted as the
  run's where its first case is in the run's test file;
- a run that never starts because the shell ends in a way the command's text does not
  name, such as an `exec` before it, is kept as one that outlives its call. So is a run
  in a comment that starts after a quote on its line
  (`echo 'done' # then; pytest tests/test_big.py`), and a run in a quoted argument
  where a quote of the same kind stands inside a later one
  (`git commit -m 'fix; pytest tests/test_big.py' && echo "it's in"`). Where only
  `cd`, `export`, `source` and `.` stand before the run, a run in a comment, after
  `\;` or in a quoted argument is kept too
  (`export NOTE="built; pytest tests/test_big.py"`);
- the session keeps one run that outlives its call. A later one of another test file
  takes its place, and the earlier run is not counted. A later one of the same file and
  the other kind, whole after `-k` or `-k` after whole, drops both, since the earlier
  run's result file would be counted as the later run's. The result file of a run that
  was replaced or dropped counts for no run the session keeps later. A run that ended in
  its call with no summary line and no result file, such as one whose pytest refused an
  option of the command, is kept as if it were open, and drops a later run in the same
  way;
- a run whose output shows no summary line is taken to have ended in its call when the
  hook reads a result file of its test file with it. Where an earlier run of that file
  left the result file unread and the run itself went to the background, the run is not
  counted;
- a run that outlives its shell call is not counted when the session's next pytest run
  ends before a hook has read the result file: that run writes the same file over it. So
  a whole run that went to the background is counted where it is the session's last
  pytest run, or where a command that names a test runner and starts no pytest, such as
  `pgrep -f pytest`, comes after it ended and before the next pytest run ends, and not
  where a `-k` run follows its end at once;
- nor is such a run counted where the context is compacted after the run ended and
  before a hook has read the result file: the SessionStart hook runs again after a
  compaction and empties the file;
- a run that outlives its shell call has no summary line, and the result file counts an
  expected failure (`xfail`) as skipped: such a run of a file where more than a tenth of
  the cases are expected failures is not counted. Nor does the result file count the
  deselected cases: such a run with a selection its command does not show is counted as
  a whole run, with the cases it ran;
- a run pytest ended early is counted with the cases it got to where the command cut
  pytest's line about it from its output (`| tail -1`), or where the run outlived its
  shell call;
- a run in which a case's teardown raised an error after the case passed or failed is not
  counted: pytest's summary line counts that case twice and the result file once;
- the result file of a run of the same file that something else started while a run that
  outlived its shell call was in that call, such as a script in the background, is
  counted as that run's when a command that is not the other run reads it;
- so is the result file of a run that an earlier shell call left going, in the
  background or past its timeout, and that counts as neither itself (two paths, a node
  id, a mark), where its first case is in the test file of the run that outlived its
  call. After `pytest -q tests/test_big.py tests/test_small.py > out.txt 2>&1 &`, a
  `pytest -q tests/test_big.py` that outlives its call while that run goes on is counted
  with the cases and seconds of the run of two paths, where a hook reads that run's
  result file before its own;
- a row whose file was removed stays, unprinted, until a session measures a slow whole
  run of another file;
- the row is an ordinary memory row, so recall can serve its sentence, and two
  repositories' rows in one namespace read alike, so the server's conflict check can
  mark one `conflicted`; both are still read by key. Where the other repository's row is
  pinned, the check refuses the write (409 `PINNED_CONFLICT`), and the repository has no
  row and no line until that row is unpinned;
- it is pytest under Claude Code only: Codex names no file for the result-file option.

`LOOM_TEST_REPORT=off` stops the note and the line, `LOOM_SESSION_MEMORY=off` the note and
the write, `LOOM_PROMPT_CONTEXT=off` the line and with it the write, and
[`code` mode](#modes) all three. `LOOM_PROMPT_PACK=off` stops none of them, and `memory`
mode keeps all three. What a session noted and the row it read are removed from its
private state when it ends, whatever it stores, and a day after their last write where it
has not ended by then. `memory.delete` on the row's key removes the row.

### Command conventions

A repository can need a flag on a command that nothing in it names, such as a type
checker that must be run without its incremental cache. A session that does not know
runs the command, reads a result it cannot use, and runs it again with the flag. With the
memory plane on and session memory not switched off, the plugin counts the flags that
sessions add this way from their shell commands, with no model call, and a later session
in the repository is told before its first run. It does so in a Claude Code session on a
POSIX host, in any checkout with a remote (or with `LOOM_REPO_REMOTE` set), with or
without code pointers: the session needs no test report and no code index.

The reader refuses a shape it does not know. A missed convention costs nothing. A wrong
line is read by every later session.

**What is read.** After each shell command, failed or not, the launcher reads the
command's text and notes its runs in the session's private state. No run of a call is
read where the call holds one of these, outside its comments and the bodies of its
here-documents:

- a backquote, `$(` or `$'` outside single quotes, or a `$"` outside quotes;
- a backslash outside quotes, before a double quote inside double quotes, or at a
  line's end anywhere;
- a quote left open;
- a parenthesis or a brace outside quotes;
- a `${` or a `$[`, inside quotes too: the quotes inside one nest;
- a `|` at a line's end. The pipeline goes on in the next line;
- the word `if`, `then`, `else`, `elif`, `fi`, `for`, `while`, `until`, `do`, `done`,
  `case`, `esac`, `select` or `function` in a simple command, wherever it stands. The
  commands of a loop or a condition are not the call's own, and a call that only
  prints such a word is not read either;
- the word `cd`, `pushd`, `popd` or `chdir` in a simple command, but for one `cd` that
  starts the call: `cd` and one plain path, ended by `&&`, `;` or a line end. A later
  one may not have run (`make && cd pkg`), and the word changes the folder wherever it
  stands: after another word (`builtin cd pkg`), in quotes, behind a `&`
  (`sleep 9 & cd pkg`), before a redirect (`cd>log pkg`) or in a pipeline, where it may
  change no folder;
- a `[` outside quotes that is joined to unquoted text before it, as in `[[`, `$[` or
  `a[1]`: the `||` and `&&` inside a test, an arithmetic form or a subscript join no
  commands;
- a `&` outside quotes that is no half of a `&&`, after a `cd` that starts the call. A
  list in the background runs in a shell of its own, and its `cd` with it. The `&` of a
  redirect between descriptors (`2>&1`) is passed over;
- a here-document whose word is not a plain word, alone or in one pair of quotes,
  whose body has no end line, whose `<<` stands inside quotes or after a `#` that
  starts a word on its line (there it opens no body), or whose `<<` stands on a line
  that ends inside quotes.

In a call that is read:

- the lines of a here-document's body and comments are left out;
- a run is a simple command of the call. The call is cut at `;`, `&&`, `||`, `|` and
  line ends;
- a later stage of a pipeline is no run;
- a simple command that holds `&`, `<` or `>` outside quotes is no run. A redirect
  between descriptors (`2>&1`) or to `/dev/null` is passed over, inside quotes too,
  where a blank takes its place in the word;
- a simple command of more than 24 words after its variable assignments is no run;
- a run is noted where its folder is in the checkout of the row the session read. Its
  folder is the command's, or the one the `cd` that starts the call changed to;
- a run in another checkout under that one is not noted. A folder that holds a `.git`,
  and every folder below it, is a submodule's, a worktree's or another clone's.

**The program.** The program of a run is the first word after its variable assignments:

- it is a bare name of 40 characters at most: a letter or `_`, then letters, digits and
  `_+-`;
- or it is the module of `python -m` or `pypy -m`. The interpreter is named by its bare
  name, with or without a version, and `-m` is its first word;
- a path is no program, so a script named by its path never is one. A name with a dot
  is no program either: a module named with one (`python -m scripts.sync`) is a file
  inside a package. Nor is a name that every JavaScript object has, such as
  `constructor`;
- a module with no dot is a program wherever its file lies. One at the root of the
  checkout (`python -m sync`, with a `sync.py` there) is counted like an installed one:
  the command does not say which it is, and a tool run in its own checkout is such a
  module;
- a word that starts another command is no program, since the flags after it are not
  its own: `time`, `env`, `exec`, `command`, `nohup`, `nice`, `timeout`, `gtimeout`,
  `xargs`, `eval`, `watch`, `sudo`, `doas`, `su`, `uv`, `poetry`, `pipx`, `npx`, `pdm`,
  `hatch`, `pipenv`, `bunx`, `uvx`, `pnpx`, `stdbuf`, `strace`, `ltrace`, `parallel`,
  `caffeinate`, `xvfb-run`, `valgrind`, `unbuffer`, `mpiexec`, `mpirun`, `ionice`,
  `taskset` and `setsid`. A wrapper that is not on this list is a program, and a flag after a script
  it runs by its path is counted as its own;
- an interpreter that is given a script is no program: `bash`, `sh`, `zsh`, `dash`,
  `ksh`, `csh`, `tcsh`, `fish`, `ash`, `busybox`, `pwsh`, `powershell`, `node`,
  `nodejs`, `deno`, `bun`, `tsx`, `ts-node`, `coffee`, `ruby`, `jruby`, `perl`, `php`,
  `lua`, `luajit`, `java`, `kotlin`, `scala`, `groovy`, `Rscript`, `R`, `julia`,
  `swift`, `dart`, `elixir`, `escript`, `erl`, `racket`, `guile`, `clojure`, `clj`,
  `bb`, `tclsh`, `wish`, `expect`, `awk`, `gawk`, `mawk`, `nawk`, `osascript`, `raku`,
  `octave`, `runghc`, `runhaskell`, `ipython`, `jython` and `py`. Nor is a module that
  runs one: `cProfile`, `profile`, `pdb`, `trace`, `timeit` and `runpy`. An interpreter
  that is not on this list is a program, and a flag after its script is counted as its
  own;
- a program of this list is never counted. It acts outside the checkout, as a release
  tool and a database client do, moves or writes the files its operands name, or runs
  what a file of recipes names: `git`, `gh`, `hg`, `svn`, `rm`, `rmdir`, `mv`, `cp`,
  `ln`, `install`, `dd`, `shred`, `truncate`, `chmod`, `chown`, `chgrp`, `touch`,
  `mkdir`, `mktemp`, `unlink`, `link`, `tee`, `tar`, `unzip`, `zip`, `gzip`, `gunzip`,
  `bzip2`, `xz`, `zstd`, `cpio`, `patch`, `kill`, `pkill`, `killall`, `mount`, `umount`,
  `crontab`, `shutdown`, `reboot`, `ssh`, `scp`, `sftp`, `ftp`, `rsync`, `nc`, `ncat`,
  `telnet`, `open`, `xdg-open`, `docker`, `docker-compose`, `podman`, `kubectl`, `helm`,
  `terraform`, `pulumi`, `ansible`, `ansible-playbook`, `aws`, `gcloud`, `az`, `vercel`,
  `netlify`, `heroku`, `fly`, `flyctl`, `firebase`, `serverless`, `systemctl`,
  `service`, `launchctl`, `curl`, `wget`, `pip`, `pip3`, `npm`, `pnpm`, `yarn`, `conda`,
  `brew`, `apt`, `apt-get`, `twine`, `cargo`, `gem`, `composer`, `go`, `dnf`, `yum`,
  `semantic-release`, `release-it`, `release-please`, `standard-version`, `np`, `lerna`,
  `changeset`, `goreleaser`, `bumpversion`, `bump2version`, `cz`, `flit`, `maturin`,
  `vsce`, `psql`, `mysql`, `sqlite3`, `mongosh`, `redis-cli`, `clickhouse`,
  `clickhouse-client`, `clickhouse-local`, `dropdb`, `createdb`, `pg_dump`,
  `pg_restore`, `prisma`, `dbt`, `alembic`, `django-admin`, `make`, `just`, `rake`,
  `tox`, `nox`, `invoke`, `ninja`, `cmake`, `gradle`, `mvn` and `bazel`;
- the programs the plugin reads as writing no file are left out by their names,
  whatever their arguments: `cat`, `grep`, `ls`, `sed`, `find` and the others of that
  list.

**The flag.** A flag is a word of the run:

- it is two dashes, then a lower-case letter, then lower-case letters and digits, in
  parts joined by single dashes: `--py39` is a flag. It has 5 to 40 characters;
- a flag written with its value (`--name=value`) is no flag, and neither is a short flag
  (`-x`);
- a flag of one or two letters (`--lf`, `--co`) is no flag. It is an abbreviation, and
  none of the words below can be read in it;
- it is counted as added only before the run's first bare word, and before a lone `--`.
  A bare word starts with no dash and holds no dot and no slash. It can be a subcommand,
  or the command a wrapper runs, and the flags after it are that one's: `--preview` in
  `ruff check --preview` is not counted as added to `ruff`;
- a run that holds the flag's word after that still carries the flag. A session whose
  first run holds it there had the flag on its first run;
- a flag whose word holds one of these words is never counted: `force`, `yes`, `yolo`,
  `confirm`, `accept`, `approve`, `assume`, `input`, `interact`, `prompt`, `ask`,
  `auto`, `override`, `batch`, `attend`, `agree`, `consent`, `always`, `hard`, `delete`,
  `remove`, `purge`, `prune`, `destroy`, `overwrite`, `reset`, `clear`, `clean`,
  `clobber`, `wipe`, `erase`, `drop`, `zero`, `truncate`, `create`, `replace`,
  `discard`, `revert`, `rollback`, `migrat`, `kill`, `flush`, `cascade`, `destruct`,
  `reverse`, `bless`, `nuke`, `undo`, `restore`, `amend`, `rebase`, `squash`, `unlink`,
  `expunge`, `trash`, `empty`, `modify`, `mutate`, `rename`, `merge`, `init`, `record`,
  `snapshot`, `baseline`, `abort`, `terminate`, `cancel`, `restart`, `update`, `fix`,
  `write`, `place`, `correct`, `gen`, `fresh`, `apply`, `noqa`, `format`, `save`,
  `commit`, `exec`, `dry`, `run`, `real`, `live`, `plan`, `skip`, `only`, `collect`,
  `stepwise`, `ignore`, `verif`, `check`, `strict`, `unsafe`, `insecure`, `allow`,
  `disable`, `bypass`, `danger`, `bail`, `changed`, `quick`, `exclude`, `select`,
  `filter`, `partial`, `subset`, `sample`, `suppress`, `lenient`, `permi`, `loose`,
  `tolera`, `waive`, `exempt`, `implicit`, `isolat`, `exit`, `fail`, `never`, `warn`,
  `quiet`, `silent`, `fast`, `test`, `lint`, `valid`, `error`, `continue`, `keep`,
  `audit`, `sign`, `hook`, `lock`, `lax`, `cov`, `sandbox`, `privileged`, `trust`,
  `install`, `grade`, `prod`, `deploy`, `publish`, `push`, `upload`, `release`,
  `remote`, `global`, `send`, `submit`, `download`, `fetch`, `pull`, `sync`, `public`,
  `share`, `expose`, `tunnel`, `cloud`, `proxy`, `telemetry`, `notify`, `mail`, `sudo`,
  `admin`, `system`, `pdb`, `watch`, `serve`, `daemon`, `follow`, `open`, `edit`,
  `wait`, `pause`, `shell`, `reload`, `repl`, `browse`, `gui`, `attach`, `inspect`,
  `stdin`, `help`, `version`, `verbose`, `debug`, `trace`, `usage`, `list`, `print` and
  `dump`. Such a flag forces or confirms, destroys or rewrites, turns a trial run into a
  real one or back, skips, narrows or weakens a check, reaches outside the checkout,
  waits for a person, or only prints what the program is;
- the lists of programs and of words are the whole of that rule. A flag of a program
  that is on neither list can be counted, whatever it does: a session that reruns a
  command with one more flag may be making a trial run real. The line states what
  earlier sessions did and gives no instruction;
- a flag followed by its value is counted only where an earlier run held that value as a
  word of its own: the command without the flag's word still holds the value. The value
  is never kept.

**What a session counts.** For each program and each of its flags the session is one of
three:

- it had the flag on its first run, when its first run of the program carries the flag;
- it converged on the flag, when its first run of the program does not carry it, a run
  that carries it where it is counted as added has an earlier run with the same words
  but for the flag's word, and from the first run that carries it more than half of its
  runs of the program carry it;
- it only ran the program.

Runs are compared by a hash of their folder and their words:

- the same words in another folder are another command;
- the folder is the command's own, or the absolute path a `cd` of the call named;
- after a `cd` to a relative path, a run is the same as another only after the same `cd`
  from the same folder. The hook is told the session's folder before the command or
  after it, so that run's folder is not known by any other name.

The state holds the program's name, the flag's word and those hashes, and no other text
of a command. It holds the session's first 32 programs and the first 48 runs of each.

A program is not counted where its first run may be unknown:

- the session may have run it in a shape that is not read, such as after `timeout`, by
  its path, with its output in a file or inside a `$(`. So every shell command is read
  for the names it holds, whether or not its runs are read. A name is a word of letters,
  digits and `_+-`, alone or as the last part of a path, in any place of the command's
  text: in quotes, in a here-document's body or after another command. A word of one
  dash and letters also names what follows its first `m`: `python -mmypy` names `mypy`;
- a program is not counted when a command names it before its first noted run, or names
  it more often than it runs it in the command of that run. `pip install mypy`,
  `grep -rn Final mypy` and a `mypy` run in a folder outside the checkout each end the
  count of `mypy` for the session;
- the state holds a hash of each such name, 512 at most. Once it holds 512, no program
  the session has not run yet is counted;
- a run the session starts another way, such as through a script or a build target, is
  not seen.

A session is counted only while its private state holds what its start wrote, and stores
nothing where it cannot tell at all:

- the start of a new session writes that state. A session whose start the hooks did not
  see has none;
- a session that is resumed gets none: it knows what its earlier part learned. A start
  after a compaction is the same session's and changes nothing;
- a session that starts with no credential gets none, also where a credential comes
  later: its shell commands are not noted;
- a session none of whose prompts can read the row gets none: one with the prompt's
  context off ([what a prompt gets](#what-a-prompt-gets)). Its shell commands are not
  read;
- runs and names are noted from the prompt that read the repository's row on. A session
  that ran a shell command before that prompt stores nothing;
- a session that ran a shell command of more than 64 KiB stores nothing;
- a session that reads a row after it noted a run or a name stores nothing. The row is a
  second checkout's, or the session's copy of its own row was removed;
- the state is removed a day after its last write, at any session's start. A session
  that lost it so stores nothing, and neither does one that lost its copy of the row:
  that copy is written once, when the row is read.

The state is a file of lines. The session's start writes the first. Each shell command
that changes the state adds one line after the others and rewrites none. So two shell
commands whose hooks run at the same time are both noted, in the order their lines were
written. Runs can be lost there: a run that its own call closed is left out of its line
where the hook read a state with no run of that program, and stays out when the other
command's line starts the program. `mytool --pretty x; ls mytool` closes its run, for
one: it names the program once more than it runs it. The session then counts fewer runs
of that program than it made, so it can miss a convention, or count one that all of its
runs would not have shown. A command that changes nothing adds no line.

**What is stored.** When the session ends, its counts go to the repository's one memory
row, in the hand-off that carries the session's turns (`memory.set`, key
`repo:<id>/command-flags/shell`, in the session's namespace, tagged `repo:<id>`,
`source:<client>` and `command-flags`):

```text
In the repository tagged repo:<id>, flags that sessions added to a command they had already run: mypy --no-incremental in 3 of 5 sessions that ran mypy, on the first run in 0; pytest flag:5d0c9a41e7b2 in 1 of 4 sessions that ran pytest, on the first run in 0.
```

- a pair of a program and a flag enters the row with the first session that converged on
  it, and its counts start there. A session before it that ran the program, with the
  flag or without, is not counted;
- for a pair the row holds, a session that ran the program counts one more session that
  ran it, and one more that converged or had the flag on its first run;
- the row names a flag by its word only for a pair it hands. Any other pair holds a hash
  of the program's name and the word, which a session matches against its own flags. So
  recall of the row, and the session primer's list of the newest memories, tell no
  session a flag that the line would not;
- a session that was handed a pair's line adds nothing to that pair's counts: it starts
  with the flag because it was told to. The counts of a pair stay as they are while the
  row hands it. A pair that a third pair overtakes is handed no more: the row names it
  by its hash again, and it counts sessions again;
- a pair counts sessions until 30 have run its program. A pair the row does not hand by
  then stays as it is: no later session writes the row for it, and it does not enter the
  row again while the row holds it;
- the row holds eight pairs. A new pair takes the place of a pair that one session
  converged on, or that counts no more and is not handed: the one whose program the most
  sessions ran. It is not stored where the row has no such pair. A pair that lost its
  place enters the row again as any other pair does;
- the write names the value the session read (`if_match_sha256`), is create-only after a
  miss, and goes under the agent that wrote the row. A row that another session wrote
  after this one read it refuses the write, and the session's counts are dropped. A
  session reads the row at its first bug report, so a long session loses its counts more
  often than a short one;
- a row whose value is not that sentence is left as it is. So is one with counts that no
  sessions give, such as more than 30 sessions that ran a program;
- a pair of the row whose program or flag is not counted is read as not there, as in a
  row written before a word joined a list. It prints no line, and the next write of the
  row leaves it out.

What leaves the machine is the program's name, three counts and the flag's word for a
pair the row hands, or a hash of the program's name and that word for any other pair,
under the repository's id. The hash has no secret part: who can read the row can try the
program's flags against it and find the word. A value the secret redaction would change
is not sent.

**What a prompt gets.** A prompt that reads as a bug report
([what a prompt gets](#what-a-prompt-gets)) carries a line for each pair the row hands,
below the test cost line, with or without code pointers:

```text
Command conventions in this repository (counted in earlier sessions, from the first that added the flag): of the 5 sessions that ran mypy, 3 first ran it without --no-incremental and then added that flag to a mypy command they had already run; none had the flag on its first mypy run.
```

- the lines go to a Claude Code session on a POSIX host, with or without the test
  report;
- a pair is handed when three sessions or more converged on it, and more converged on it
  than had the flag on their first run. A pair counts 30 sessions at most, so those
  that converged are a tenth or more of the sessions that ran the program. Those counts
  start at the first session that converged on the pair, and the line says so;
- a prompt gets two lines at most, for the pairs with the most converged sessions;
- the line gives the counts and no instruction;
- the row is read with one `memory.get`, by the script that reads the test cost row, and
  waited for 2.5 s at most. A read that fails or takes longer adds nothing;
- the session keeps the row it read, with the checkout it was read in. A later bug
  report in that checkout sends no read;
- the line is made of the row's program, flag and counts. A value that is not the stored
  sentence prints nothing and is not overwritten;
- `namespace.audit` and the mentor leave that read out of the exact-key reads of the
  namespace and of the agent, as they do the test cost row's. A server of an earlier
  release counts it, one a session and checkout.

What it does not do:

- the line names no time. What a command takes is the [command cost](#command-cost) line's;
- a command behind a `&&` or a `||` is noted as a run whether or not the shell ran it:
  the reader has the call's text, and no command's result. A session's first run of a
  program can so be one that did not run;
- a `cd` that starts a call and fails before a `;` or a line end is followed all the
  same: the runs after it are noted in the folder it named;
- a change of folder or a program that the call's text does not spell as its own word
  is not seen: an alias, a shell function, an `eval`, a variable that expands to one. A
  run after such a change is noted in the command's folder;
- a session none of whose prompts read the row stores nothing: one with no bug report, one
  in a checkout with no remote and no `LOOM_REPO_REMOTE`, and every session with the
  prompt's context off;
- a convention that no longer holds stays in the row while the row hands it, since the
  sessions that are handed it do not count. So does a pair that 30 sessions did not
  hand, until a new pair takes its place in a full row: while the row holds it, a
  convention that starts to hold later is not counted. `memory.delete` on the row's key
  removes the row;
- the row is an ordinary memory row, so recall can serve its sentence and the server's
  conflict check reads it, as with the test cost row. The sentence names the flags of
  the pairs the row hands, and no other;
- it is Claude Code only: the launcher that reads the shell commands is Claude Code's,
  and a Codex session reads no row and notes no run;
- it does nothing on Windows: a `cd` there can name a folder by a path the reader does
  not resolve (`/tmp/...`, a folder under the shell's own root), so no run is noted and
  no row is read.

`LOOM_TEST_REPORT=off` and `LOOM_PROMPT_CONTEXT=off` each stop the note and the line,
`LOOM_SESSION_MEMORY=off` the note and the write, and [`code` mode](#modes) all three.
`LOOM_PROMPT_PACK=off` stops none of them, and `memory` mode keeps all three. A session
with no credential notes nothing and reads no row. What a session noted and the row it
read are removed from its private state when it ends, whatever it stores and with or
without a credential, and a day after their last write where it has not ended by then.

### Command cost

A build, a type check or a test run can take minutes, and nothing in the repository says
so. A session that does not know starts the command with the default timeout of a shell
call, has it ended or moved to the background there, and spends model requests waiting
for it. With the memory plane on and session memory not switched off, the plugin notes
what each slow shell call took, with no model call, and a later session in the
repository is told before it starts one. It does so in a Claude Code session on a POSIX
host, in any checkout with a remote (or with `LOOM_REPO_REMOTE` set): the session needs
no test report and no code index. A call whose one timed program is a pytest run of one
test file, in a session that has the test report, is the test cost row's
([what a whole run costs](#what-a-whole-run-costs)).

**What is read.** After each shell call, failed or not, the launcher reads the time the
host says the call ran (`duration_ms` in the hook's payload, which leaves out a
permission prompt) and whether the call reached its timeout: the host moved it to the
background there, or ended it and says so in the failure's text. A call is noted when it
took 60 s or reached a timeout that long. A call in the background, one the person
stopped or moved to the background, one the host gave neither a time nor a reached
timeout for, one of over an hour
and one that ran outside the checkout are not noted. Neither is a call before the
session's first bug report: that prompt reads the repository's row, and the note starts
there, so a session with no bug report measures nothing.

**How a call is named.** By the programs it ran whose time is the repository's. The time
is the call's, and a call often holds more than one command: an edit, a type check and a
test run, or a build and an echo of its status. Each command of the call is one of three:

- **Quick**, whatever the repository, and no part of the name: a shell builtin (`echo`,
  `export`, `source`), a program that reads or moves files, a git command that works on
  the checkout alone (`git status`, `git diff`, `git checkout`), and `python` given its
  script inline (`-c`, `-`, a here-document). A builtin or a program is quick by its
  bare name: `./test` is the repository's script, and of unknown cost. `python` given
  an inline script is quick by any path. A command that only assigns variables adds
  nothing.
- **Timed**, and named by its program and at most two bare words that follow it at once:
  `cargo test`, `npm run build`, `make check`, `uv run pytest`. `python -m <module>`
  stands as the program, for a module with no dot that is itself timed
  (`python -m pytest`; not `python -m pip`, nor `python -m scripts.build`, a file of
  the checkout). A program written as a plain path is named by the path's last part
  (`./gradlew test` is `gradlew test`). Flags, paths and every later word are left
  out, so two calls that differ only in them are one. A build tool and a package runner
  are timed whatever they start, a script that deploys or publishes included
  (`make deploy`, `npm publish`). A name that would say nothing of what ran is no name,
  and its call is not noted. There are three, each with a word after it: a runner that
  is the call's program or that a word before it starts (`make -j8 check`,
  `make V=1 check`, `npm --prefix web run build`, `uv run make -j8 check`), where a
  redirect after it leaves the runner (`make > build.log`); the `run` of a tool whose
  `run` takes a program or a file and the `exec` of `npm`, `pnpm`, `yarn` or `bun` by any
  of its spellings, `npm x`, `bun x`, `pnpm dlx` and `yarn dlx`
  (`uv run --extra dev pytest`, `go run ./cmd/server`, `cargo run --release`,
  `npm exec -- tsc`, `pnpm dlx --package typescript tsc`); and a shell, an interpreter
  or a wrapper started by `npx`, `bunx`, `uvx` or `pnpx`, the `run` of `uv`, `poetry`,
  `pdm`, `hatch` or `pipenv`, or such an `exec`
  (`uv run python scripts/build.py`, `npx tsx build.ts`, `pnpm exec node build.js`). `npx`, `bunx`, `uvx` and `pnpx` start a program only as
  the call's program or after a word that starts one: after any other word they are
  that word's target (`make npx`). Any other word after a program is its own, a
  target, a script, a folder or a filter: `make eval`, `npm run profile`, `tox run`,
  `vitest run`, `mypy python`. A wrapper outside these lists is not known as one
  (`corepack npx tsx build.ts` is named `corepack npx tsx`), nor is `uv tool run`, nor
  `cargo make` before a flag (`cargo make --no-workspace build` is `cargo make`). The
  quick programs are a closed list, so any other program is timed, and the words after
  it, quoted or not, are read as its bare words.
- **Of unknown cost**: a wrapper (`timeout`, `env`, `sudo`), a shell or an interpreter
  given a script file, `docker`, `ssh`, `curl`, a database client, a git command that
  reaches a remote, `sleep`. The call's time may be that command's, so the call is not
  noted.

A call is named by its distinct timed programs, sorted, three at most: `python -m mypy`
and `python -m pytest` for a call that ran both. A call that is not read (a
substitution, a loop, a shell keyword as a word, a later `cd`), that puts a part in the
background with `&` (a `&>` or `|&` redirect reads as one), or that ran no timed program
is not noted. Only the first stage of a pipeline is read (`| tail -20` is left out).
Every command of the call's text names it, whether or not the shell ran it:
`make build || make clean` is a call of both.

**The row.** At the session's end one `memory.set` stores the repository's row, key
`repo:<id>/command-cost/shell`, tagged `repo:<id>`, `source:<client>` and `command-cost`,
with at most two entries of 60 s or more:

```text
In the repository tagged repo:<id>, shell calls that take a minute or more: a call that ran `cargo test` can take about 310 s; a call that ran `npm run build` and `npm test` ran past a timeout of 120 s.
```

The row keeps the longest time a call of the same programs took, whether it failed or
not. A longer call raises the measure where it is over a quarter more, and a shorter one
lowers nothing: a build that finds its outputs made and a test run that finds its results
cached end sooner, and the next cold run takes the long time again. A set of programs
whose calls only ever reached their timeout is held with that timeout until one ends
after longer. A measure that has since become too high stays until a costlier call takes
its place: a new set of programs takes a free place, else the place of the cheapest entry
where it costs over a quarter more. The write revises the row the session read and fails
where another session wrote it since. A bug report in another checkout drops the calls
the session noted before it.

**The line.** A bug report carries one line for the row's entries, under the command
conventions lines:

```text
Command cost in this repository (measured in earlier sessions). A shell call that ran `cargo test` can take about 310 s; it may need a timeout of about 470000 ms, more than the default 120000 ms.
```

The timeout is one and a half times the measure, and the line names it where it is over
the default. The line gives measures and no instruction, and the plugin changes no
call's timeout for it.

**What leaves the machine.** The names of each call's timed programs and seconds, under
the repository's id, and the row only where the secret redaction leaves its text as it
is. No flag but python's `-m` is sent, and no word with a `/`; a `.` only in an
interpreter's version (`python3.11`). A bare word after a program is part of its name, so a folder of one lower-case word is sent with it (`pytest tests`), and
`pytest` and `pytest tests` are two entries.

**Who can write the row.** Anyone who can write the namespace. The line is made of the
entry's parts and never of its text, and an entry is read only where each name is one
the plugin itself would give: a program name, for python `-m` and a module name, and at
most two short lower-case words, 120 characters in all; three names an entry, two
entries, a cost of an hour at most. Within that, a writer can
make the line name programs no session ran, and since nothing lowers an entry, a cost
that is too high stays until the row is written again by hand.

**What it does not do.** It does not say which of a call's programs took the time: a call
that ran a type check and a test run is told as that pair, and the time of a quick
command or an inline script is charged to the call's programs. The same programs in two
folders, or with different flags or paths, are one entry, which holds the longest. The
time of a script that `source` runs, of what `find -exec` starts and of a later stage of
a pipeline (`cat list | xargs make`) is charged to the call's programs too. A call
with a flag between the `run` of `uv`, `poetry`, `pdm`, `hatch` or `pipenv` and what it
starts is not noted (`uv run --frozen pytest`), nor is one whose script after that `run`
is spelled like a wrapper (`pdm run watch --port 3000`) or one that sends a `run`'s
output to a file (`cargo run > out.log`). A wrapper script of a build tool is no runner
(`./gradlew --info test` is `gradlew`), and an interpreter that `pnpm`, `yarn` or `bun`
starts with no `exec`, `x` or `dlx` stays in the name (`pnpm tsx build.ts` is `pnpm tsx`). A redirect between a runner and its target
leaves the runner (`make 2>err.log check` is `make`), and a bare word after a word
that starts a program reads as that program (`npx tsx build` is named). It notes no call with a wrapper or a script
file, so a repository whose slow command is `bash scripts/test.sh` gets no line. A
failed call whose own output starts a line with `Command timed out after` reads as one
that reached its timeout. A command that never ends, such as a development
server, is held as one that ran past its timeout and can take one of the line's two
places. A bare word after the program is taken as a subcommand: one that is a secret the
redaction does not know would be sent in the name. A Claude Code that gives hooks no
`duration_ms` notes only the calls it moves to the background at their timeout.

The switches are the command conventions': `LOOM_TEST_REPORT=off` and
`LOOM_PROMPT_CONTEXT=off` each stop the note and the line, `LOOM_SESSION_MEMORY=off` the
note and the write, and [`code` mode](#modes) all three.

## The code shunt

Inside an indexed checkout, `loom-code-shunt.mjs` denies a bulk read and puts the
index's answer in the denial: a file's functions, methods, classes and structs with their
lines and headers, a symbol's definition, the tracker's verdict. A denial costs the agent a
request, so the hook gives one only when it holds that answer in full.

Under Claude Code the shunt judges the `Read` and `Grep` tools, and a shell command one of
whose parts runs `cat`, `bat`, `less`, `more`, `nl`, `tac`, `head`, `tail`, `sed`, `grep`,
`rg` or `gh`. The plugin's `hooks/hooks.json` holds one handler per program, each with an
`if` such as `Bash(cat *)`, so any other shell command starts no process. A command that
runs two of the programs, or one Claude Code cannot split into parts (a `case` block, a
process substitution, a heredoc with a redirect), starts several handlers: the first claims
the call with an empty file in the OS temp dir, named by the session and the tool call, and
the others exit at once. Only [Codex](codex.md), which starts the shunt before every shell
command, refuses a `git grep` or `awk` slice: a rule that names more than the program, such
as `Bash(git grep *)`, starts its hook for every command holding `$()` or backticks. Under
Claude Code one starts the hook only beside a listed program
(`git grep -n Foo a.py | head -5`), and is then counted as a part of a command of several
parts, which is never refused.

| Tool call                                                                     | Denied when                                                                                                                          |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `Read` of a whole file                                                        | the file is indexed, unchanged since the indexed commit, longer than `LOOM_SHUNT_MAX_LINES` (800), and outlined in full by the index |
| `Read` with `offset` / `limit`, or a `sed -n` / `head` / `tail` / `awk` slice | the span exceeds `LOOM_SHUNT_READ_CAP` (0 = off); at most twice per file per session                                                 |
| `cat`, `bat`, `less`, `more`, `nl` or `tac` of a whole file in Bash           | the whole-file rule, when the read is the whole command                                                                              |
| a grep for one symbol name in one file                                        | once per symbol per session, when the index holds exactly one definition, in a file unchanged since the indexed commit               |
| `gh issue list --search`, `gh search issues`                                  | once per query, answered by `tracker.duplicate_check` with the closest reported items                                                |

Everything else passes: targeted reads, greps over a directory, single-file greps, files
the checkout changed, unindexed repositories, and any call the index does not answer in
full within 2.5 s. A Bash command of several parts (`;`, `&&`, `||`, a newline or a pipe) is
never denied, because a denial withholds every part; its reads and greps are still
counted. A shell command the shunt is started for with no read, no search of files and
no issue search in it is not judged: under Claude Code it exits before any git call or
request, and under Codex it costs no git call while the checkout's repository lookup is
current and renews one ten minutes old. The same command passes on the next try after a
symbol or tracker-shunt denial.

### Only files unchanged since the indexed commit

The shunt answers a call only from a file whose content in the working tree is its
content at the indexed commit. It takes a base commit that the checkout and the server's
mirror both hold: the indexed commit when the checkout has it, else the merge base of
`HEAD` with the remote's copy of the indexed branch, or `HEAD`, and then
`code.changed_paths` lists the files that differ from the base to the indexed commit. A
file in that list or in `git diff` from the base to `HEAD` runs as `changed_since_index`;
an edit runs as `modified`, and a new or ignored file as `untracked` (`git status`, asked on
every call). With no base both hold, a server that cannot tell, or one older than the
plugin, nothing in the checkout is answered (`index_base_unknown`), nor when more than
20,000 files are in the checkout's own diff or more than 5,000 in the server's list
(`base_diff_capped`). An answer also needs the index's outline to name the indexed commit
as its `as_of.commit`, and a symbol answer its definition's file unchanged. An outline at
another commit runs, and the next call looks the repository up again. That commit is the
server's indexed head as it last read it: up to 30 seconds old, and moved once an ingest
pass has written the commit. So for a short while after the index moves on, an answer can
still carry the newer commit's lines. Staleness alone does not turn the shunt off: however far the checkout is from
the indexed commit, a file unchanged since that commit is answered, and the refusal names
it.

A checkout on a branch the server does not index reads the index of the repository's
default branch (the server's `default_branch`, else the remote's `HEAD`), then `main`,
then `master`, then the first index listed.

### The refusal

Every refusal has three parts: the line "Answered from the Loom code index at `<sha7>`
instead of running `<tool>` on `<path>`; this is the result, not an error.", the answer,
and "To run the original anyway, repeat the identical call once." The identical call
within ten minutes runs (`repeat_allowed`), and so does a whole read of a file, or a grep
for a symbol, that another call was just answered for. Every call the answer names
carries `namespace="<ns>"` with each value quoted as in JSON, and the text stays under
9,000 characters: a long declaration list ends with the `code.outline` call for the rest.

### A rename plan's changed files

A `loom_code_rename_plan` call starts the shunt too. The call runs with the files the
checkout changed since the indexed commit added to its `changed_paths`: the committed part
above, and `git status` with untracked files, so the plan never edits a file that differs
locally. A call that names no `namespace` also gets the checkout's `org` and `namespace`,
so the plan and its changed files are of one repository. The hook approves the call
as it rewrites the input (`permissionDecision: "allow"` with `updatedInput`): the op is a
read that edits nothing. A plan whose `namespace` or `org` names another repository runs as
sent, as does one in a checkout whose changes cannot be told (`index_base_unknown`,
`base_diff_capped`), one whose list would pass the op's 5,000 paths and one whose
`changed_paths` the op refuses: not a list of strings, or a path not repository-relative.
Apply the plan by running its `patch_command`.

### Turning it off

`LOOM_CODE_SHUNT=off` stands the shunt down everywhere, `git config loom.codeShunt off` (or
`local_first`) in one repository. Either way every read and search runs and is recorded as
`shunt_off` unless `LOOM_SHUNT_REPORT=off`, a rename plan runs as sent and is not recorded,
and the index is not asked. To search your working tree for everything, set `local_first` / `LOOM_CODE_LOCAL_FIRST=on`: the shunt stands down the same
way and the primer skips the code map.

### Lookups and logs

Repository detection is cached ten minutes. Before a tool call the shunt gives the
lookup's `code.repos` 2 s, or `LOOM_SHUNT_RESOLVE_TIMEOUT_MS` when that is lower, so a
lookup can hold the call about 3 s; the shunt ends within 4 s, and the host stops it at
5 s and runs the call. A lookup that does not answer in time is retried after a minute
rather than cached as "not indexed", and at once by a hook that would wait longer, such
as the prompt hook. Each read or search the shunt judges is one event of the session (what it
did and why, the tool, path, line range and search pattern, the tokens the call let in,
and the answer it follows), kept in the session's spool in `$TMPDIR` before the hook
replies. A detached `loom-code-events-flush` posts the spool to `code.hook_events` at 20
lines, a minute after its last post, at Stop and SessionEnd, and once it has been idle
ten minutes. A line leaves the spool only once the server stored or refused it: a server
without the op (404) gets nothing for an hour, a chunk that got no answer, a 408, 429 or
5xx is posted again unchanged, and a line older than seven days is dropped.
`LOOM_SHUNT_REPORT=off` records nothing and names no session on the MCP connection; an
issue search records no event. `LOOM_SHUNT_GREP=off` and `LOOM_SHUNT_BASH=off` exempt
the Grep tool and the Bash tool respectively.

The repository's **Agent use** tab on the dashboard's **Repositories** page shows these
events: what the index answered, what ran locally and why, what the agent did after an
answer, and each session's timeline. `loom agent-use --client claude-code` prints their
counts per repository ([agent use and session timelines](../code-index/agent-use.md)).

`claude --bare` skips hooks, so none of this runs there; the
[grep shim](grep-shim.md) covers that case. The operations are described in
[code index operations](../code-index/operations.md).

## Skills

| Skill                      | Loads when                                                                 | Does                                                                                                                                                                                                                                               |
| -------------------------- | -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom-code`                | about to grep or open files in an indexed repository                       | which `code.*` op replaces the reflex and how to read its answer                                                                                                                                                                                   |
| `loom-memory`              | a fact is stated, decided or corrected; the end of a substantial task      | what is durable memory and what is scratchpad, how to write a fact a later session can trust, the end-of-task review                                                                                                                               |
| `loom-mentor`              | which operation serves documents or records; a hint; "what can Loom do"    | the situation → plane → op map and what each hint code means                                                                                                                                                                                       |
| `loom-optimize`            | "optimize my namespace", "memory search is bad", a namespace-health line   | `namespace.audit`, a plan the owner approves, `memory.move` with redirects ([guide](../../guides/optimize-namespace.md))                                                                                                                           |
| `loom-session`             | "save this session", "resume", "where was I on this branch"                | lists the saved briefs, restores the one the user picks (the brief with the client's compaction summary, or with `--transcript` every recorded turn as well), or saves one; it never loads a brief unasked                                         |
| `loom-setup`               | only when you run `/clickhouse-loom:loom-setup`; the model cannot load it  | writes, updates or removes [the instruction block](#the-instruction-block) in `CLAUDE.md`, or in the `AGENTS.md` that Claude Code reads (`bin/loom-setup.mjs`); where prompts get the index's pointers it writes none and removes the one it finds |
| `loom-status`              | a tool says unauthenticated, the primer is missing, "is Loom working?"     | checks the Node runtime (installs it only on your yes), runs the client check, names the one fix                                                                                                                                                   |
| `loom-switch`              | only when you run `/clickhouse-loom:loom-switch`; the model cannot load it | relays the answer of the [switch](#off-the-record) the prompt hook applied, then answers the prompt that followed it                                                                                                                               |
| `improve-loom-for-my-repo` | the end of a session in which the code tools missed                        | turns the session's misses into reproducible findings for maintainers                                                                                                                                                                              |

`loom-session` runs `bin/loom-brief.mjs` (`list`, `get [N | KEY] [--transcript]`,
`save`); nothing in it runs on its own.

## Checking it works

- After a few tool calls, the dashboard shows the session's observations and,
  with logging on, its conversation. `run.get` on `cc-<session_id>` replays the run.
- `/clickhouse-loom:loom-status` runs `bin/loom-client-status.mjs` from the plugin: the server it
  would call, which lookup supplied the token and whether the MCP tools send that token
  to that server, whether the token is accepted and can write the namespace, capture
  batches that never reached the server, whether the checkout's instruction file
  holds [the instruction block](#the-instruction-block) where it needs one, why a prompt in this checkout
  does or does not get code pointers ([the `pointers` check](#what-a-prompt-gets)), and
  the `code hook: …` lines: the index the code hook matched for the checkout, whether it
  can tell which files are unchanged since the indexed commit, and the events waiting to
  be posted ([a wrong answer from the index](../../guides/code-hook-wrong-answer.md)). It
  needs nothing but the plugin.
- `loom doctor --client` (the operator CLI, from a source checkout or the server image)
  adds the Claude Code and Codex wiring checks and the same code hook lines.

## Troubleshooting

Start with `/clickhouse-loom:loom-status`; it names the cause in one line. It runs its checks with
`sh`: on Windows without Git Bash, run `node <plugin root>/bin/loom-client-status.mjs`
instead. Where the session's MCP connection carries the indexed checkout and there is
no memory to prime, the working state is a session start that prints only the line
naming the switches, or nothing in code mode. A checkout
no index holds, one with no git remote and a lookup the server did not answer each
still print their line, unless `LOOM_INJECT_CONTEXT=false` or `LOOM_CODE_MAP=false` is
set.

| Symptom                                                      | Cause                                              | Fix                                                                                                                                                                                                                |
| ------------------------------------------------------------ | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| a hook error says `node` was not found                       | no `node` on the `PATH` Claude Code starts with    | set `PATH` in the `env` block of settings.json to the whole search path with that Node's directory first, such as `"PATH": "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"`, or the `loom-status` skill; restart |
| every hook error quotes `[stdin]:1`, a `SyntaxError`         | Claude Code older than 2.1.139 drops `args`        | update Claude Code                                                                                                                                                                                                 |
| hooks fail and nothing is captured, though Node is installed | the first `node` on that `PATH` is older than 18   | put Node.js 18+ first on that `PATH`, or run the `loom-status` skill; restart                                                                                                                                      |
| MCP server "needs authentication"                            | no Node for the header helper, or no token found   | the `loom-status` skill names which                                                                                                                                                                                |
| no primer, nothing captured                                  | server unreachable, or no token found              | `loom-status`; check `~/.loom/config.json`                                                                                                                                                                         |
| prompts get no code pointers                                 | the `pointers` check of `loom-status` names it     | index the repository on this Loom, join its namespace, or wait for the index; for an index that is another repository's (a fork's parent's), `--config prompt_pack=on`                                             |
| tools answer, captures do not                                | the token is viewer-only on the write namespace    | mint a writer token                                                                                                                                                                                                |
| Conversations page empty                                     | conversation logging is off for the namespace      | the **Record conversations** switch on the dashboard's Conversations page, or `conversation.set_logging`                                                                                                           |
| a hook added in a new release never fires                    | the installed plugin is older than the server      | `claude plugin update clickhouse-loom@loom`                                                                                                                                                                        |
| every tool listed twice                                      | a user or local `loom` MCP entry beside the plugin | `claude mcp remove loom -s user`, or `-s local` in the project it was added for                                                                                                                                    |
| reads denied in a repo you work on locally                   | the file is indexed and unchanged since its commit | repeat the call once, or `git config loom.codeShunt off` in that repository, or `--config local_first=true` / `LOOM_CODE_LOCAL_FIRST=on`                                                                           |
| `Hook cancelled` at exit                                     | SessionEnd hooks ran past the client's budget      | update the plugin (its entry hands the event off); with `LOOM_SESSION_END_WAIT` set, raise `CLAUDE_CODE_SESSIONEND_HOOKS_TIMEOUT_MS`                                                                               |

## Other clients

`hooks/hooks.generic.json` maps the same lifecycle events to the same scripts for any
client that runs a command with the hook payload as JSON on stdin; replace
`${LOOM_PLUGIN_DIR}` with the plugin directory's absolute path. The scripts probe several
common payload field names, and read the client name from their third argument
(`… PostToolUse codex`) or `LOOM_CLIENT`; unnamed, they assume Claude Code. Such a
client's [checks](../runs.md#checks) take a command's exit status only from an
`exit_code` or `exitCode` in the tool result, since a failure event alone would leave
the pass after a failure unrecorded; a runner's summary line counts as it does under
Claude Code. For a client that can only export a transcript, see
[transcript capture hooks](index.md#transcript-capture-hooks).

## Search your past sessions

The plugin stores chat turns with `conversation.append`, and only when conversation
logging is on for the namespace. An old session that was never recorded is not
searchable until you import it
([import chat history](../../guides/import-chat-history.md)).

1. An admin, or you in a namespace that is yours alone, turns logging on with
   `conversation.set_logging` (`enabled` true) or the **Record conversations** switch. `conversation.threads` then lists the session.
   While the switch is off, `conversation.append` answers `stored: false` and
   `reason` `logging_disabled`.
2. Ask the agent what an earlier session decided. It calls `loom_search`. The
   `conversations` section of that result is `conversation.search`: the turns ranked by
   their words (BM25) and by meaning, fused. A hit is an excerpt, 200 characters centred
   on the match unless `LOOM_CONVERSATION_SEARCH_EXCERPT_CHARS` is changed. For an exact
   error or phrase the agent passes `phrase` to `loom_search`, which then lists the turns
   that hold it, newest first. For a time window it calls `conversation.search` through
   `loom_op` with `since` or `until`, the call the section's last line names. Read the
   whole turn with `conversation.get` through `loom_op`
   (`{"op": "conversation.get", "arguments": {"thread_id": "<id>", "include_messages": true, ...}}`).
   `conversation.get` is not on the default tool list.
3. Pass `agent` `*` on `conversation.threads` and `conversation.search` when the
   turns were written by another agent, including `ingest-cli` from an import.

A token whose read scope is narrower than the namespace does not receive those hits
through `loom_search`. `search.query` with a token minted `--read-scope own_user` and
`--read-user-id` set returned `conversations.results` `[]`. The same token calling
`conversation.search` is refused: `AUTH_INSUFFICIENT`, because the op cannot keep its
answer inside that token's read scope. `search.query` with `--read-scope own_session`,
or `own_user` without a pinned user id, returns `IDENTITY_INCOMPLETE`: `search.query`
takes no `user_id` or `session_id`, so the scope cannot be filled in. Ranking and the
excerpt are in
[searching past sessions](../conversations-and-sessions.md#searching-past-sessions).

## Related

- [Codex plugin](codex.md): the same scripts with Codex wiring.
- [Import chat history](../../guides/import-chat-history.md).
- [MCP clients](mcp-clients.md): connecting without the plugin.
- [Agent integration guide](../../guides/agent-integration.md).
- [Operations reference](../../reference/operations.md): every op the hooks call.
