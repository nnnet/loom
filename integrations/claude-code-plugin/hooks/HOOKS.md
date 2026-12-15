# Hook lifecycle

`hooks.json` is the Claude Code wiring; Claude Code reads it for the wiring
only and warns on any other key, so the notes live here. The Codex plugin
runs byte-identical copies of these scripts with its own wiring
(`integrations/codex-plugin/hooks/hooks.json`, which says what differs and
why). `hooks.generic.json` maps the same scripts onto a hand-wired client's
events. Claude Code runs each script as `node <script> <Event>` with no
shell; the other wirings as `sh bin/loom-node <script> <Event> [client]`,
where the launcher finds Node 18+ (README, "Which Node"). The event name is
the first argument, the client (`codex`, …) the optional second; the payload
is JSON on stdin.

## What every hook guarantees

- **It never fails the host session.** Every path exits 0 and a thrown error
  is swallowed. A hook that ends in `runHookMain` (`lib/loom-client.mjs`)
  writes that error's first line to stderr under `LOOM_HOOK_DEBUG=on`, with
  bearer tokens and JWTs redacted, also when `loom-record` runs it in the
  hook; nothing else reaches stderr. The one
  exception is a missing Node: Claude Code reports `node` not found, and the
  launcher exits 1 with one `loom:` line on stderr; both are non-blocking
  errors.
- **It is bounded.** Each request is aborted at the request bound: 5× the
  round trip SessionStart measured against the server, clamped to
  3,000–8,000 ms (`lib/hook-bounds.mjs`); `LOOM_HOOK_TIMEOUT_MS` overrides it.
  An unref'd exit timer at the same bound ends the process if a request
  hangs. Stdin is awaited for at most one second, and a payload over 32 MB is
  dropped unparsed.
- **It asks the configured server only.** No request follows a redirect: a
  3xx answer is a failed request, so nothing a hook sends goes on to another
  host.
- **A recording script does not hold the session.** The scripts that only
  send data print nothing the host reads. Claude Code's wiring starts them
  through `loom-record`. At a prompt, after a tool call, at Stop and at
  SessionEnd it writes
  the payload to a job file (`loom-record-<Event>-<ms>-<pid>.json`, mode 0600), starts
  one detached process that runs the event's recording scripts on it, and
  exits, so the host waits for node to start, one file write and one spawn,
  whatever the server's round trip. With no credential it starts nothing,
  and after a tool call it starts one only where `loom-capture` records
  something of the call (**loom-capture**, below).
  The job file is on disk before the hook returns and the detached process
  has its own session and no inherited stdio, so the hand-off outlives the
  hook and the host process, and the host cannot end it (**SessionEnd
  budget**, below). It does not outlive a machine or container
  that is torn down when the client exits: what the process had not sent by
  then is lost, so such a host sets `LOOM_SESSION_END_WAIT=true` and its
  SessionEnd hook sends the session's close itself (**SessionEnd budget**,
  below). When the
  detached process cannot be started, the event's records
  are lost; when it dies, its job file stays, the client status check counts
  it, and `node loom-record.mjs <Event> - <job file>` replays it. Either
  way no cursor has moved, so the next Stop sends the conversation turns
  again. The job file holds the payload as the host sent it, the prompt or
  the tool input and output included; what the scripts send is redacted.
  That process has no stderr: to see a recording script's error under
  `LOOM_HOOK_DEBUG=on`, start the script itself with the payload on stdin.
  Before a compaction `loom-record` runs the event's scripts in its own
  process and exits when they have returned, so the
  working-memory note is written before the compaction's primer reads it.
- **An event starts one process.** `loom-record` also runs, in the hook
  itself and side by side, the scripts whose answer the host waits for: a
  prompt's two lookups and a bug report's test cost, command conventions
  and command cost lines (`loom-prompt-pack`, `loom-prompt-recall`, `loom-prompt-rows`;
  **What a prompt gets**, below, says which are on), after a tool call the
  file context, the mentor hint, the blast radius, the tests line and the
  test report, each for the tools its row names, and at Stop the gates. It
  prints what they answered as one answer, each script's text unchanged on a
  line of its own, in the order of the events table: the code pointers, then
  the test cost, command conventions and command cost lines, then the
  recall; a file's
  memory, then its test line; the reasons of the gates that hold a stop as
  one block. Of those it loads only the scripts for the call's tool whose
  plane the install's mode runs (**Modes**, below), of a prompt's three
  scripts and the test gate at Stop only the ones the options turn on, after
  a shell command the test line only when the command may have written a
  file (**loom-test-gate**, below), the test report only when it starts a
  test runner or its output shows a pytest refusing the report's option
  (**loom-test-report**, below), and none where there is none; the recording
  scripts are loaded in every mode, and each checks its plane itself. One
  that throws or does not load has no answer and the others keep theirs. So
  does one still running when the wait for its answer is over: a second
  before the launcher's own exit (twice the request bound plus ten seconds),
  and two seconds for the file context after a read. Before it starts the
  detached process at a prompt it writes the run's begin to the session's
  run state (**loom-run**, below), with the checkout lookup the scripts
  share. Before a tool call the host starts the one script wired for the
  tool, the shunt or the file context, and before a shell command none,
  unless the command runs a program the shunt judges (**loom-code-shunt**).
- **Where a hook has nothing to add, less is waited for.** Under Claude Code
  a shell command starts no process before it unless it runs a program the
  shunt judges and, after
  one that only reads, a process that loads no code script; a tool call that
  leaves nothing to add and nothing to record starts one process, which
  reads the payload and exits, and no second one (in code mode every call
  but an edit, a shell command that may have written a file, a Loom code
  tool's answer and the read or grep that follows one; in every mode the
  harness's meta tools); no stop is the
  test gate's to hold unless the install asks for it (the `stop_test_gate`
  option); the session's
  end waits for a hand-off; and a session whose MCP connection carries the
  checkout is told nothing about it at its start (**loom-session-start, the
  plugin's own MCP entry**).
- **A prompt waits for the code pointers, where they are sent, no longer than
  one bound** (`LOOM_PROMPT_PACK_TIMEOUT_MS`, 2,500 ms), which their repository lookup
  and their answer share: pointers that have not arrived by then are
  skipped. A searched prompt that reads as a bug report asks for the listwise
  pick, a model call on a server that names a pick model, and has another bound
  in place of that one: `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS` (6,000 ms), on every
  server and whatever the first variable says. A named question asks for no pick
  and keeps the first bound, whatever it reads as. The bound holds where the
  repository lookup is cached. A lookup that is asked gives each of its
  requests 500 ms at least, whatever is left of the bound, so on a slow
  server the hook ends later: 500 ms past the bound when the listing used it
  up and the index's status is still asked for, and 1,500 ms past it at most
  (7,500 ms for a bug report, 4,000 ms for another prompt), when the lookup
  waited the whole bound for another process's lookup of the checkout and
  then made its own three requests. No search is sent after a lookup that
  used the bound up. The recall beside them has the request bound, and each
  read of a bug report's repository rows is waited for 2,500 ms at most
  (**loom-prompt-rows**, below).
- **It is safe without Loom.** No credential means no request (the only
  exception is the first-session sign-up below). A server that is down,
  slow, or answers 401/403/404 degrades to "nothing injected, nothing sent".
- **It reads the transcript in bounded pieces.** A tail, a head and tail, or
  a byte window from a cursor (`lib/transcript.mjs`); only the test and
  validate gates read it whole, and not at all past 64 MB. A line without its
  newline is still being written and is never consumed.
- **It keeps its state in `$TMPDIR`** (`lib/tmp-state.mjs`,
  `loom-<kind>-<sha1(key)[0:12]>`). Losing a state file only makes the next
  run behave like the first.
- **It does not recurse.** A Stop gate blocks at most once per distinct
  state and never when `stop_hook_active` is set. No hook calls a tool, and
  the PostToolUse capture skips Loom's own tools.
- **Conversation capture has exactly one path**: `loom-conversation`. The
  primer tells the model never to call `conversation.append` itself.
- **Hooks do not retry.** A write that must land (conversation turns, a
  session brief) goes through the detached flusher and a cursor: the cursor
  moves only when the write landed, so the next event re-sends.
- **Conversation turns land in transcript order.** The server stamps a turn
  when its `conversation.append` arrives, so the flusher sends a Stop's turns
  one at a time, starts none after four request bounds, and stops at the
  first that fails; turns sent side by side could store a reply before its
  own prompt.

The payload is normalized once (`normalizePayload` in `lib/loom-client.mjs`):
Claude Code's field names are canonical, the other spellings a generic
client may use (`sessionId`, `transcriptPath`, `toolName`, `toolInput`,
`tool_result`, `output`, `user_prompt`) fold onto them, and a field of the
wrong type is dropped. The code hook (`loom-code-shunt`) is the exception: it
reads each client's own field names through that client's adapter
(`lib/adapters/<client>.mjs`; for Claude Code and Codex, `tool_name`,
`tool_input`, `session_id` and `cwd`; for Cursor, `conversation_id` too; for
Copilot CLI, `sessionId`, `toolName` and `toolArgs`; for Gemini CLI,
`timestamp` too; for OpenCode, the event's `tool`, `input`, `sessionID`, `id`
and `codemode`) and maps no other spellings onto them.

## Off the record

A person types `loom: off-record` as a prompt's first line (or runs the
user-only `loom-switch` skill) to keep the rest of the session out of Loom,
`loom: on-record` to resume, `loom: no-recall` to answer one prompt without
recall or file context, and `loom: help`. Under Claude Code `loom-record`
applies the switch before anything else reads the session and blocks a
prompt that is only a switch, or whose `off-record` could be kept nowhere,
with the person's answer; under Codex and the generic wiring
`loom-session-switch` does, first at each prompt, and tells the agent to
reply with the answer (`lib/session-switches.mjs`). Cline's prompt hook
applies it before `loom-run` and gives the agent that answer with the next
tool call, which it cancels with the person's line for a prompt that must
not run ([Cline hooks](../../cline/README.md#off-the-record)).

- **State.** One record per session under `~/.loom/state/sessions/`
  (`lib/session-lineage.mjs`, `lib/durable-state.mjs`): the off spans
  `[start, end)`, the session it was forked from and the time before which
  its history was copied. SessionStart writes it: a fork of an off session
  starts off, a fork of an unknown one never sends its copied history, and a
  `/clear` of an off session stays off, through the client's MCP project
  context file (`lib/mcp-project.mjs`), which every start publishes. A
  record that cannot be read is off. An off switch whose record cannot be
  written holds the session off through `$TMPDIR/loom-offhold-<12 hex>.hold.json`
  for as long as the temp directory keeps it, and says so.
- **The send gate.** Every request goes through `requestJson`, which, while
  the hook's session is off, sends only the run's mark: `run.begin` with the
  goal `(off the record)` and no request, `run.complete` with no final
  response and no recalled keys, both with `metadata.off_record: true`, and
  `run.progress` with the turn and wait alone (`lib/off-record-gate.mjs`). The hook that reads such a session's payload
  sets `LOOM_GATE_OFF=1` in its environment, which the detached processes it
  starts inherit. An agent-mode token renewal (a `POST` to `/oauth/token`,
  in its own process) carries no session content and still runs.
- **While off.** `loom-record` starts only the scripts the host waits for
  that send nothing, a detached copy only for the run's mark and its turn
  and wait (at a prompt, a wait, an interrupt, a Stop, a tool call that
  clears a wait or follows a Stop, and the end), and nothing before a
  compaction. `loom-tool-hold` denies
  a Loom MCP tool call; `bin/loom-brief.mjs` refuses with the same line,
  exit 3. Every other script returns before any request.
- **After.** Every send keeps only what may leave: no turn whose time falls
  in a span, no turn after an `off-record` line in the same input that no
  span accounts for (a switch a prompt hook did not see, which is then kept
  as a span), no compaction summary written over a span, no switch line. A
  session that ever went off writes no working-memory note, sends no brief
  window that touches a span and no repository rows at its end, and its runs
  keep the mark. The working-memory hook keeps an `off-record` line no span
  accounts for, in the transcript or the turn journal, as a span too, and
  writes no note while one cannot be kept.
- **No recall.** A `loom: no-recall` prompt starts no prompt lookup, and its
  tool calls get no file context or shunt until the next prompt; a first
  prompt's recall is not spent. Typed alone, it covers the next prompt.

## Events, in firing order

Timeouts are the host's default unless noted. "Output" is what the host
receives on stdout.

| Event                                                                                                                                      | Script                | Reads                                               | Output                                              | Side effects                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Off                                                                                                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------ | --------------------- | --------------------------------------------------- | --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| SessionStart                                                                                                                               | loom-session-start    | cwd, session_id, source                             | primer text, or JSON with a notice (below)          | memory.instructions_sync (new default-branch commit), context.pack (with `attention_slot`), code.repos/index_status/map, with `LOOM_CODE_PRIMER_BUNDLE` set a code.read count and, when the repository fits, a code.read bundle, task.counts, namespace.get, conflicts.list (count only), memory.proposals (count only, for capture review), session.brief_list, collection.list; the needs-attention markers under ~/.loom/state/ and the notice throttle in the tmp dir; GET /v1/health: its round trip is cached as the RTT bound, its `version` feeds the server version warning, and its run flags are kept for the run's hooks, also under `LOOM_INJECT_CONTEXT=false`; in a checkout that configures pytest, one line in the file `CLAUDE_ENV_FILE` names and an empty result file; under Claude Code, one line in that file that sets `LOOM_RUN_ID` (**the run id**, below); in an indexed checkout the code hook's local changes against the indexed commit (code.changed_paths behind the index), and the flusher of code hook spools idle for 10 minutes; at a new session's start, the session's state for the command conventions, which a resume removes | `LOOM_INJECT_CONTEXT=false`; the run id line: `LOOM_RUN_LEDGER=off`                                                          |
| UserPromptSubmit, first, under Codex and the generic wiring                                                                                | loom-session-switch   | prompt, session_id, cwd                             | JSON additionalContext                              | none: applies a `loom:` switch to the session record and tells the agent to reply with its line (Off the record, below)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | none                                                                                                                         |
| UserPromptSubmit                                                                                                                           | loom-record           | the payload                                         | JSON additionalContext                              | keeps the run's begin in the run state; stamps the run's turn open, with no wait, in the session's `run-progress` state for the detached process; starts one detached process, which runs the event's `detached` rows; runs the event's `in loom-record` rows itself and prints their context as one answer                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | each script's own                                                                                                            |
| UserPromptSubmit, in loom-record                                                                                                           | loom-prompt-pack      | prompt, cwd, session_id                             | its context                                         | code.search, or code.symbol, code.callers or code.impact for a named definition; no request with the pointers off; under `auto` none of those unless the server holds the checkout's own repository, and one code.repos where no lookup has answered; for a test line one `git ls-files`, and the test is noted in the test gate's session state                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | `LOOM_PROMPT_PACK=off`                                                                                                       |
| UserPromptSubmit, in loom-record                                                                                                           | loom-prompt-rows      | prompt, cwd, session_id                             | its context                                         | for a bug report, one memory.get each for the test cost row (with a test report), the command conventions row and the command cost row, unless the session keeps the row; no request for any other prompt                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `LOOM_TEST_REPORT=off`                                                                                                       |
| UserPromptSubmit, in loom-record                                                                                                           | loom-prompt-recall    | prompt, cwd, session_id                             | its context                                         | context.pack                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_PROMPT_RECALL=off`                                                                                                     |
| UserPromptSubmit, detached                                                                                                                 | loom-run              | prompt, session_id, cwd                             | none                                                | run.begin on the first prompt, with the checkout's repository, branch, HEAD and merge base; then, once the begin is answered, run.progress at every prompt: the turn open, no wait, `last_action: prompt`; appends the turn journal                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_RUN_LEDGER=off`                                                                                                        |
| UserPromptSubmit, detached                                                                                                                 | loom-namespace-health | cwd, session_id                                     | none                                                | namespace.audit, once per session; the verdict goes to the session's state file                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `LOOM_NAMESPACE_HEALTH=off` (the audit); the capture-review line follows capture review's switch                             |
| PreToolUse Read\|Grep, and Bash running a program the shunt judges (cat … rg, gh), and the Loom rename-plan tool (`loom_code_rename_plan`) | loom-code-shunt       | tool_name, tool_input, cwd, session_id, tool_use_id | JSON permission decision                            | code.repos; behind the index, code.changed_paths once per checkout, HEAD and indexed commit; before a deny one code.outline, or code.symbol then the definition file's code.outline, or tracker.duplicate_check; deny text; $TMPDIR code-call (claim), code-local, code-changed, code-answers; one event per read or search it judged in the session's spool, which a detached loom-code-events-flush posts to code.hook_events (`LOOM_SHUNT_REPORT=off` records none); it also runs before a loom_code_rename_plan call, which it allows with the checkout's changed files added to its `changed_paths`, recording no event                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_CODE_SHUNT=off`, `git config loom.codeShunt off`, `local_first` (events still recorded)                                |
| PreToolUse Bash for a command that names `pytest`                                                                                          | loom-test-limit       | session_id, tool_name, tool_input, cwd              | JSON updatedInput                                   | none: reads the test cost row the session's prompt kept; gives a call that runs that file whole the timeout the line names, where a call can ask for it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `LOOM_TEST_REPORT=off`                                                                                                       |
| PreToolUse Edit\|Write\|MultiEdit\|NotebookEdit                                                                                            | loom-file-context     | tool_input, session_id, agent_id                    | JSON additionalContext                              | run.intent with each file of the checkout the edit changes that the run has not recorded, while the server's `run_intent_hook` is on, waited at most 800 ms, and a line for each other active run that changes the same code (**loom-file-context, other runs**); memory.for_file for each file the edit changes (an apply_patch: up to three), unless this agent context was shown the file in the last 30 min; then up to three lines naming the sections that describe the file's symbols, those the edit names or changes first, from the file's last answer, with no request                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `LOOM_FILE_CONTEXT=off` (the lookup); `LOOM_RUN_LEDGER=off` (the intent)                                                     |
| PreToolUse loom tools                                                                                                                      | loom-tool-hold        | tool_name, session_id                               | JSON permission decision                            | none: denies a Loom tool call while the session is off the record                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | none                                                                                                                         |
| PermissionRequest, Notification, Interrupt, PreToolUse AskUserQuestion                                                                     | loom-record           | the payload                                         | none                                                | for the notifications `permission_prompt`, `idle_prompt` and `agent_needs_input`: notes the run's turn and wait in the session's `run-progress` state, stamped above the last stamp; where they changed, starts one detached process for loom-run with that stamp in its job                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_RUN_LEDGER=off`                                                                                                        |
| PermissionRequest, Notification, Interrupt, PreToolUse, detached                                                                           | loom-run              | session_id, the job's stamp                         | none                                                | run.progress with the stamped turn and wait (Host events, below): a question asked in the session, a permission prompt, a turn an interrupt or an idle prompt ended                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_RUN_LEDGER=off`                                                                                                        |
| PostToolUse Read\|Grep\|Bash, in loom-record                                                                                               | loom-file-context     | tool_*, cwd, session_id, agent_id                   | JSON additionalContext                              | memory.for_file for each file of the checkout the call read that this agent context has not been shown: at most three per call, 40 per session; the block ends with the sections that cover the file                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `LOOM_FILE_CONTEXT=off`                                                                                                      |
| PostToolUse loom tools, in loom-record                                                                                                     | loom-mentor-hint      | tool_name, tool_response                            | JSON additionalContext                              | none                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `LOOM_MENTOR_HINTS=off`                                                                                                      |
| PostToolUse Edit\|Write\|MultiEdit, in loom-record                                                                                         | loom-blast-radius     | tool_input, cwd, transcript                         | JSON additionalContext                              | code.impact; code.test_gate for a file's first edit (`LOOM_TEST_GATE=off` or `block` stops that one); run.intent with the edit's diff headers, while the server serves it, and a line for each other active run that changes the changed symbols, or whose code calls them or is called by them, once per run and symbol (**loom-blast-radius, other runs**)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_BLAST_RADIUS=off` (code.impact); `LOOM_RUN_LEDGER=off` (the intent)                                                    |
| PostToolUse Bash\|PowerShell, in loom-record                                                                                               | loom-test-gate        | tool_input, cwd, transcript                         | JSON additionalContext                              | code.test_gate for each changed file the command names, once per file; not loaded for a command that only reads                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `LOOM_TEST_GATE=off` or `block`                                                                                              |
| PostToolUse, PostToolUseFailure Bash, in loom-record                                                                                       | loom-test-report      | tool_input, tool_response, error                    | JSON additionalContext                              | none: reads the result file a pytest run of the command wrote for the session, at most 2 MB, and notes in the session's state what a run of one test file cost; not loaded for a command that starts no test runner                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_TEST_REPORT=off`                                                                                                       |
| PostToolUse, PostToolUseFailure, PreCompact, Stop, SessionEnd                                                                              | loom-record           | the payload                                         | the one answer of the event's `in loom-record` rows | starts one detached process for the event's `detached` rows, after a tool call only where loom-capture records something of the call or the run's report is due, and runs the event's `in loom-record` rows itself; before a compaction, it runs all of them itself; at Stop, and after a tool call whose report is due, it stamps the run's turn and wait in the session's `run-progress` state and hands the stamp to the detached process; at SessionEnd it removes that state and reads the session's test report once more, for the cost of a run that outlived its command, and removes it; after a shell command it notes its runs and what a slow call took, and at a SessionEnd with no credential it removes the session's command conventions and command cost state (**loom-record, command conventions**, **loom-record, command cost**)                                                                                                                                                                                                                                                                                                                  | each script's own                                                                                                            |
| PostToolUse, PostToolUseFailure, detached                                                                                                  | loom-capture          | tool_*, session_id, cwd                             | none                                                | observe.record; code.outcome; the recalled-keys stash; run.progress with what the call did (`last_action`: a program, tool or path, never an argument), the checks a shell call ran (**loom-run, checks**), and the commits and pull request it made (**loom-run, commits**), at once after a wait, a Stop, a check, a commit, a push or a pull request, else at most once a minute (`progressDue`, which reads on the host path the marker and, for an edit or a move, the run flags and the intent state), off the record only the wait it clears or the turn it reopens; run.intent with the files the call changed or moved (`git mv`, `git rm`, a directory's files included) that the run has not recorded, at once, while the server serves it; after an answered AskUserQuestion, one decision.record per answered question (**loom-run, asked decisions**); started only for a call it records something of                                                                                                                                                                                                                                                   | no token; `LOOM_RUN_LEDGER=off` (the run's report, intent and decisions); `LOOM_CAPTURE_ASKED_DECISIONS=off` (the decisions) |
| PreCompact, in loom-record                                                                                                                 | loom-capture          | session_id                                          | none                                                | observe.crystallize                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | no token                                                                                                                     |
| PreCompact, in loom-record                                                                                                                 | loom-working-memory   | transcript, cwd                                     | none                                                | working_memory.set                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `LOOM_WORKING_MEMORY=off`                                                                                                    |
| PreCompact, in loom-record                                                                                                                 | loom-session-memory   | transcript, cwd                                     | none                                                | memory.set_from_messages of the turns since the last hand-off, via the flusher                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `LOOM_SESSION_MEMORY=off`                                                                                                    |
| PreCompact, in loom-record                                                                                                                 | loom-session-brief    | transcript, cwd                                     | none                                                | session.brief_save via the flusher, naming the session's run                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_SESSION_BRIEF=off`                                                                                                     |
| PreCompact, in loom-record                                                                                                                 | loom-file-context     | session_id                                          | none                                                | none: forgets which files the session was shown, which records it was handed, which sections and edit lines it printed and the files' anchored symbols                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | `LOOM_FILE_CONTEXT=off`                                                                                                      |
| Stop, detached                                                                                                                             | loom-capture          | session_id                                          | none                                                | observe.crystallize; starts the flusher of the session's code hook events                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | no token                                                                                                                     |
| Stop, detached                                                                                                                             | loom-conversation     | transcript, last_assistant_message                  | none                                                | conversation.append via the flusher                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_CAPTURE_CONVERSATIONS=false`                                                                                           |
| Stop, detached                                                                                                                             | loom-usage            | transcript                                          | none                                                | cost.record_turns                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `LOOM_USAGE=off`                                                                                                             |
| Stop, in loom-record                                                                                                                       | loom-test-gate        | transcript, cwd                                     | JSON block once                                     | only with the `stop_test_gate` option or LOOM_TEST_GATE=stop: code.test_gate, when the transcript shows no test run since the last code change (`testedSince`); with LOOM_TEST_GATE=block, unless the named tests ran                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | off unless asked for                                                                                                         |
| Stop, in loom-record                                                                                                                       | loom-validate-gate    | transcript                                          | JSON block once                                     | namespace.validate                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `LOOM_VALIDATE_GATE=off`                                                                                                     |
| Stop, in loom-record                                                                                                                       | loom-namespace-health | cwd, session_id                                     | JSON block once                                     | none: tells the stored verdict once (namespace.audit is asked here by a wiring with no detached process, on the first Stop, and when the prompt's ask is overdue); else, at most once a session, the capture-review line the session start left                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `LOOM_NAMESPACE_HEALTH=off`                                                                                                  |
| Stop, detached                                                                                                                             | loom-working-memory   | transcript, cwd                                     | none                                                | working_memory.set when the note changed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `LOOM_WORKING_MEMORY=off`                                                                                                    |
| Stop, detached                                                                                                                             | loom-session-memory   | transcript, cwd                                     | none                                                | memory.set_from_messages via the flusher, once 40 turns follow the last hand-off or two do and it is 30 minutes old                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_SESSION_MEMORY=off`                                                                                                    |
| Stop, detached                                                                                                                             | loom-run              | session_id, cwd, last_assistant_message, transcript | none                                                | run.progress: the turn ended, no wait, the checkout's branch, HEAD and merge base, and where the namespace's Record conversations switch reads on, the reply's first sentence as `doing` (at most 300 characters, redacted)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | `LOOM_RUN_LEDGER=off`                                                                                                        |
| SessionEnd, detached                                                                                                                       | loom-capture          | session_id                                          | none                                                | observe.crystallize; starts the flusher of the session's code hook events                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | no token                                                                                                                     |
| SessionEnd, detached                                                                                                                       | loom-conversation     | transcript                                          | none                                                | the turns since the last Stop                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | as Stop                                                                                                                      |
| SessionEnd, detached                                                                                                                       | loom-run              | transcript, reason                                  | none                                                | run.complete with the checks the session reported and the commits made since the run began, awaited                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `LOOM_RUN_LEDGER=off`                                                                                                        |
| SessionEnd, detached                                                                                                                       | loom-working-memory   | transcript, cwd                                     | none                                                | working_memory.set for a session that ended inside a turn in the last 15 minutes, which no Stop wrote                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | `LOOM_WORKING_MEMORY=off`                                                                                                    |
| SessionEnd, detached                                                                                                                       | loom-session-memory   | transcript, cwd                                     | none                                                | memory.set_from_messages of the turns since the last hand-off and, for a slow whole run of one test file and for the command conventions row, one memory.set each, via the flusher                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `LOOM_SESSION_MEMORY=off`                                                                                                    |
| SessionEnd, detached                                                                                                                       | loom-session-brief    | transcript, cwd                                     | none                                                | session.brief_save via the flusher, naming the session's run                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `LOOM_SESSION_BRIEF=off`                                                                                                     |

A `detached` row runs in the process `loom-record` starts and an
`in loom-record` row in `loom-record` itself, not as a hook of its own, and
only for the tools its row names; the Codex and generic wirings start those
scripts directly, each at the event its row names (`loom-namespace-health`
at Stop only, and under Codex `loom-working-memory` not at SessionEnd and
`loom-run` at no notification and no AskUserQuestion), and each prints its
own answer. Where no launcher runs, `loom-run` and `loom-capture` stamp the
run's turn and wait themselves.
`hooks/loom-flush.mjs` is not wired to an event: the hooks above spawn it
detached (`lib/flush-job.mjs` holds its job shapes and delivery policy).

### Host events

The run's live state reads events the hosts added late. The Claude Code and
Codex payloads under `tests/fixtures/hook-payloads/` were captured from Claude
Code 2.1.346 and Codex 0.177.4, then scrubbed of ids and paths.

- **Which hosts accept them.** Claude Code runs a PermissionRequest hook
  from 2.0.45 and an Interrupt hook from 2.1.335; an older build warns about
  an event key it does not know and ignores it. Codex runs PermissionRequest
  from 0.122.0 and Interrupt from 0.150.0. Its `hooks.json` parser refuses an
  unknown key at the file's top level only: under `hooks` it skips an event
  it does not know. Codex reads a plugin's hooks from 0.126.0, so every build
  that reads this file knows PermissionRequest, and Codex 0.149.0 loads it
  with its `Interrupt` key and runs every other hook.
- **The order of a wait under Claude Code.** A permission prompt is a
  PermissionRequest, then a `permission_prompt` notification that names no
  tool. A question the agent asks with AskUserQuestion goes through the same
  prompt: its PreToolUse, a PermissionRequest of AskUserQuestion, then the
  notification, so the run keeps `asked_in_session`. In auto mode a choice
  the mode leaves to the person raises no PermissionRequest, only an
  `agent_needs_input` notification. An `idle_prompt` notification follows a
  turn that ended. It reports the turn ended under a newer stamp, also after
  a Stop, whose own report may not have landed.
- **A wait under Codex.** A command that needs the person's approval raises
  a PermissionRequest that names the shell tool `Bash`, with the command and
  the agent's justification as `tool_input`.
- **Interrupt.** Claude Code's carries `reason`: `stop` for an interrupt
  typed by the person, `permission_denied` for a refused prompt. Codex's
  carries `turn_id` and `model`, and no reason.
- **Stop.** Both hosts' payloads carry `last_assistant_message`, which
  `doing` reads before the transcript.
- **What Codex says of a shell call.** A shell command Codex runs carries
  `CODEX_THREAD_ID` and `CODEX_SESSION_ID`, both the hooks' `session_id`,
  and `CODEX_CI=1`, which Codex sets for every command. Its PostToolUse
  names the tool `Bash`, and its `tool_response` is the command's output
  text, with no `is_error` and no exit code, also when the command failed.
  No hook field or variable tells `codex exec` from an interactive session:
  `permission_mode` names the approval policy only (`default` for
  `on-request`, `bypassPermissions` for `never`).

## Modes

With `schema_profile=plugin`, the Claude Code plugin takes its mode from the
endpoint's `mode` query parameter: `memory`, `code` or `both` (the default). The
same endpoint selects the MCP listing. Codex and hand-wired clients use
`LOOM_MODE` for their hooks without changing their MCP listings.

What a hook sends belongs to one of three planes. **memory** is what the
session's memory is made of or read from: tool observations, the
conversation, briefs, the working-memory note, the session hand-off the
server extracts facts from, recall, a file's memories and the repository
rules sync and offer. **code** is the
code index: the shunt and the events it records, the prompt's code pointers,
the blast radius, the test gate and the outcome of a code lookup. **ledger** is the session's own
record: the run, the code it changes and its usage counters.

| Mode     | Planes               | The plugin's MCP entry lists                                | Ops a session can send                                                                   |
| -------- | -------------------- | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `both`   | memory, code, ledger | `coding`, less four of its tools                            | every op in the events table                                                             |
| `memory` | memory, ledger       | the listing without its code tools, and the duplicate check | no `code.*`                                                                              |
| `code`   | code, ledger         | the code tools alone, bound or unbound                      | `code.*`, `run.begin`, `run.progress`, `run.intent`, `run.complete`, `cost.record_turns` |

- **Every script names its plane** (`planeEnabled` in
  `lib/loom-client.mjs`). One whose plane is off sends no request and prints
  nothing; a script of one plane returns before it reads its payload. The
  wiring is the same in every mode: an event starts its one process, and
  `loom-record` loads the scripts the host waits for only where the mode
  runs their plane and, for a prompt's three scripts and the test gate at
  Stop, the options turn them on. In code mode a shell command starts no
  process before it, unless it runs a program the shunt judges, and
  `loom-record` after it, which
  runs the test line, only for a command that may have written a file, and
  the test report, only for one that starts a test runner or shows a pytest refusing the report's option; no tool call is handed to a detached process unless the session
  asked the index something (**loom-capture**, below) or the run's report
  is due; a Stop runs the test gate, where the install asks for it, and
  hands the run's report to a detached process; a
  compaction has nothing to record.
- **The ledger runs in every mode.** `run.begin` carries the first prompt
  (the run's goal), `run.progress` the run's live state, `run.intent` the
  files an edit changes, `run.complete` the last assistant text, and
  `cost.record_turns` the usage counters, also in code mode.
  `LOOM_RUN_LEDGER=off` and `LOOM_USAGE=off` turn them off.
- **SessionStart probes `GET /v1/health` in every mode**, for the request
  bound and the server version warning.
- **Code mode captures nothing**: no `observe.record`, no
  `conversation.append`, no brief, no working-memory note, no session
  hand-off, so the server has nothing to extract and makes no model call for
  the session. It reads no memory either: no primer pack, no recall, no file
  context.
- **Memory mode sends no code request.** The headers helper names the
  checkout's repository (`X-Loom-Repo`) but looks up no index and binds no
  code namespace, so the file lookup has no team-rules namespace to ask and
  covers the person's own. A first prompt that names a definition gets the
  recall, which a session with the code plane leaves to the code index.
- **The MCP entry leaves out the tools of the `coding` toolset whose op a
  script runs in that mode.** In `both` and `memory`: `loom_context_pack`
  (loom-session-start and loom-prompt-recall load the pack) and
  `loom_working_memory_set` (loom-working-memory writes the note). In `both`
  alone: `loom_tracker_duplicate_check` (loom-code-shunt asks the tracker
  record for an issue search, which needs the code plane, so memory mode
  keeps the tool). Each op still runs through `loom_op`. The listing follows
  the entry's URL, not the session's hooks: where a script is switched off
  by its variable, and for the redirect in a checkout that is not indexed or
  under `claude --bare`, no script runs the op and `loom_op` is the way to
  it. The entry also lists no `loom_activate` and declares
  no MCP resources: the entry's startup instructions carry the profile that
  tool and the `loom://primer` resource return, and one paragraph in place of
  their rules.
- **The MCP listing needs a server that reads `?mode=`.** An older one
  ignores it and lists both planes; the hooks follow the mode either way.
  The Codex plugin's entry is fixed and lists what it always did.

| Script                 | Plane                                                                                                                                                                                                                                      |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| loom-blast-radius      | code; ledger (the run.intent of the changed symbols)                                                                                                                                                                                       |
| loom-capture           | memory (observations, crystallize, recalled keys); code (`code.outcome`); ledger (the run's report after a tool call; store writes, under Codex); memory and ledger (the asked decisions)                                                  |
| loom-code-events-flush | code                                                                                                                                                                                                                                       |
| loom-code-shunt        | code; its `gh` issue-search redirect asks the tracker and runs with memory too                                                                                                                                                             |
| loom-conversation      | memory                                                                                                                                                                                                                                     |
| loom-file-context      | memory; where code runs, a read or an edit renews a lapsed repository entry; ledger (the run.intent before a file's first edit)                                                                                                            |
| loom-flush             | memory: every job it delivers is a memory script's                                                                                                                                                                                         |
| loom-mentor-hint       | memory and code together: a hint names the plane a session is not using                                                                                                                                                                    |
| loom-namespace-health  | memory                                                                                                                                                                                                                                     |
| loom-prompt-pack       | code                                                                                                                                                                                                                                       |
| loom-prompt-recall     | memory; where code runs, a prompt naming a definition is left to the code index                                                                                                                                                            |
| loom-prompt-rows       | memory                                                                                                                                                                                                                                     |
| loom-record            | ledger (the run's begin, turn, wait, store writes); memory (a late run's cost, shell command runs); each script it starts checks its own plane                                                                                             |
| loom-run               | ledger                                                                                                                                                                                                                                     |
| loom-session-brief     | memory (the brief); ledger (the run the brief names)                                                                                                                                                                                       |
| loom-session-memory    | memory                                                                                                                                                                                                                                     |
| loom-session-start     | memory (pack, tag, task, brief, collections, recording and attention lines, the question and capture notices, command conventions state); code (scope, map); ledger (store writes, the run flags, the presence notice and the run id line) |
| loom-session-switch    | ledger: applies a switch to the session record and sends nothing                                                                                                                                                                           |
| loom-test-gate         | code                                                                                                                                                                                                                                       |
| loom-test-limit        | memory: reads the test cost row the session's prompt kept and sends nothing                                                                                                                                                                |
| loom-test-report       | ledger: reads the session's own test report in every mode and sends nothing; memory: notes what a run of one test file cost                                                                                                                |
| loom-tool-hold         | ledger: reads the session record and sends nothing                                                                                                                                                                                         |
| loom-usage             | ledger                                                                                                                                                                                                                                     |
| loom-validate-gate     | memory                                                                                                                                                                                                                                     |
| loom-working-memory    | memory                                                                                                                                                                                                                                     |

## What a prompt gets

Two lookups can answer a prompt before the model reads it. Memory recall
sends the first 2,000 characters of the prompt and the code pointers'
search the first 2,000 characters of its search text (the request on one
line, without the heading lines of a filled-in form and the sentences that
only instruct the agent), secrets redacted, to the server, and each adds
what comes back to the request; the code pointers' search also sends a
prompt of more lines or characters with its lines, to 20,000 characters.
Three install options decide which run; a variable of the same meaning
outranks its option, and a wiring with no install option (Codex, a
hand-wired client) sets the variable.

| Option           | Variable              | Default | What it does                                                                                                                                                                                                                                                                                                                                |
| ---------------- | --------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `prompt_pack`    | `LOOM_PROMPT_PACK`    | `auto`  | `auto`: `loom-prompt-pack` searches the code index with the prompt and adds up to three pointers where the server the session talks to holds the checkout's own repository, and sends no prompt text where it does not. `on`: it searches whatever index the repository lookup matched to the checkout. `off`: never. Needs the code plane. |
| `prompt_recall`  | `LOOM_PROMPT_RECALL`  | `first` | `first`: `loom-prompt-recall` asks memory once, on the first qualifying prompt. `on`: on every qualifying prompt. `off`: never, and the SessionStart primer of a new session searches memory for the project instead of listing its pinned and newest rows. Needs the memory plane.                                                         |
| `prompt_context` | `LOOM_PROMPT_CONTEXT` | on      | Off: neither lookup runs, whatever the two rows above say, and a bug report gets no test cost, command conventions or command cost line. The plugin adds nothing to a prompt and sends its text to no lookup.                                                                                                                               |

A prompt that reads as a bug report also gets the lines of three memory rows
of the checkout's repository, the test cost line, the command conventions
lines and the command cost line (**loom-prompt-rows**, below). Their script sends no prompt text and
needs the memory plane alone. With `prompt_pack` off the lines still come,
as they do in memory mode and in a checkout no index holds. `prompt_context`
off removes the lines too, and so does `test_report` off.

`prompt_pack` and `prompt_recall` are free text at install. `true`, `yes`
and `1` read as `on`, as for every other switch. Any other value that is not
`auto` (`prompt_pack`), `first` (`prompt_recall`) or an off word (`off`,
`false`, `no`, `0`) turns the lookup off; for the recall the status check
(`bin/loom-client-status.mjs`, the `prompt recall` line) names it. The same
check's `pointers` line says what the code pointers do in the checkout it is
run in: the mode (`off` when `prompt_context` or the install's mode rules
them out), the option as set, whether this Loom holds the checkout's own
repository, whether the token reads that index, the index's stage, and the
risk one test search read. It asks the hooks' server with the checkout's
remotes and one fixed question, never a prompt, and sends no search where
the pointers are off or the server holds no index a prompt would be searched
in.

- **Under `auto` a prompt goes only to the index of the checkout's own
  repository.** The hook reads what the last repository lookup found for the
  checkout (lib/repo-scope.mjs: the entry SessionStart writes, and the hooks
  around a read, a search or an edit renew once it has lapsed). The prompt is
  searched when that entry says the server holds the repository at the
  checkout's `origin` remote in an index this session reads (`own`). An index
  the lookup matched any other way is another repository's, and the prompt is
  not sent to it: the `upstream` remote's or another remote's, the one a
  fork's parent has, the one `code_repo` names, and one whose owner and name
  match on another host. The server says which host each entry's repository is
  on (`repo_key` in `code.repos`, from the entry's remote) and the hook
  compares it with the origin's host and path (`ownRepository` in
  lib/repo-scope.mjs). A server that sends none is taken at its word only for
  an entry added by its remote, which is named `owner/name` on GitHub and
  `host/owner/name` elsewhere; an entry the operator configured is named
  freely and is then not searched under `auto`. A session in a checkout this Loom does not index, or on a Loom used
  for memory alone, sends no prompt text to the code index.
- **The lookup carries no prompt text**, and the hook makes it only where no
  lookup has answered in the last ten minutes, where the one the session
  made as it started (SessionStart's, the MCP headers helper's) ran out of
  time, or where one with less time than the prompt's bound (the code
  hook's 2 s, the file context's 1 s) did. It then asks itself
  (`code.repos`, with the remotes' owner and name), so the one prompt of a
  headless run still gets its pointers. Any other
  answer stands for ten minutes, also one the server did not give: within
  them the hook sends no request at all where the answer is not the index of
  the checkout's own repository, and a failed lookup sends nothing. A
  checkout that becomes indexed gets pointers from the first prompt after a
  lookup finds it.
- **The lookup's answer is kept per server and per token.** The entry's file
  is named by the checkout's root, the server asked and the token it was
  asked with, because what a server lists depends on all three. Two sessions
  in one checkout that talk to different Looms, or as different principals,
  never read each other's answer.
- **`on` searches whatever index the lookup matched**: the checkout's own, else the `upstream` remote's, another remote's,
  a fork's parent's or the one `code_repo` names. It also looks a checkout
  up whenever its entry has lapsed. With `prompt_pack` off the hook returns
  before it reads the payload. The agent has the code tools either way, and
  where prompts get no pointers the instruction block says when to search
  (**loom-session-start, setup line**, below).
- **`prompt_context` off is for a session whose prompt already carries
  Loom's answer**: a pipeline that calls Loom through the SDK, puts the
  pointers or the records into the prompt and then starts the agent. Set
  `LOOM_PROMPT_CONTEXT=off` in that session's environment, or the option for
  an install only such sessions use. The SessionStart primer is not a
  prompt's context and has its own switch (`LOOM_INJECT_CONTEXT=false`); the
  context a tool call gets (a file's memories, the blast radius, the tests
  line) keeps its switches too.
- **The instruction block follows `prompt_pack` and the checkout's index.**
  Where prompts get pointers there is none: under `on`, and under `auto`
  where the last repository lookup found the checkout's own repository in
  an index; under neither where that lookup found an index still being
  built or stopped on an error, whose searches are incomplete, so that a
  prompt there may get none. The pointer block
  of a search answer says of itself that its
  lines are candidates to check and that a search is for a task none fits,
  so a block would say it again on every request. A prompt that gets no such
  block has no line there that names the search: one the hook sends no
  pointers for, and a named definition, callers or impact question, whose
  answer opens with a line of its own. `loom-setup` writes none there and
  removes the one the file holds, and then the one in the AGENTS.md Claude
  Code reads once a CLAUDE.md that held only the block is gone. Where
  prompts get no pointers it writes the block, and nothing in memory mode,
  in a checkout a lookup found in no index, or with an invalid endpoint.
  SessionStart saves the setting (the option, or `LOOM_PROMPT_PACK`) for the
  setup and status scripts, whose shell gets no option. Under `on` a block
  the file holds reads as one to remove: the setup line and `loom-status`
  say so. Under `auto` both leave a current block alone: the file is one a
  clone of the repository and a clone of a fork of it share, and the fork's
  prompts get no pointers. They still name a block from an older plugin or
  with edits, and a CLAUDE.md that holds only the block beside an AGENTS.md
  with text of its own. `prompt_context` off changes neither the saved
  answer nor the block: the block is a committed file, and a session that
  silences its prompts leaves it as the repository holds it. Such a session
  has pointers only where its pipeline put them in the prompt.

## Hooks

- **loom-session-start, first session.** With no credential anywhere
  (LOOM_API_KEY, the `token` option, ~/.loom/config.json, ~/.loom/token) the
  hook calls the server's agent self-signup once, writes the token to
  ~/.loom/config.json (0600) and the claim code to ~/.loom/claim-<namespace>.txt
  (0600), and the primer points the user to the claim page (`claim_url`), where
  the code works once with a password of their own; a single-user server returns
  its one identity, so there is no claim code and the primer just says it
  connected. The MCP headers helper receives neither the token install option
  nor `LOOM_API_KEY` or `LOOM_API_KEY_FILE` from Claude Code's plugin. Outside
  workload agent mode, with no resolved credential, the helper waits for this
  hook's credential, under Claude Code and under Codex alike. The wait is
  bounded by `LOOM_MCP_HOOK_WAIT_MS` (5 s, under Codex's 10 s helper limit),
  before the helper signs up through the same lock itself.
  `LOOM_AUTO_SIGNUP=off` disables it; a server without self-signup (404) or
  rate-limiting it (429) leaves the machine without a credential and the primer
  says how to get a token by hand. A token given as the `token` install option
  is first copied into ~/.loom/config.json, where the headers helper can read
  it. So is LOOM_API_KEY, or the token in the file LOOM_API_KEY_FILE names,
  where Claude Code runs the hook for its plugin (CLAUDE_PLUGIN_ROOT set, not an
  agent): it keeps both variables from the plugin's helper. None replaces a
  saved token: when the hooks use another token than the helper will send, from
  LOOM_API_KEY or the named file, or the helper will find none, the primer says
  to save the hooks' token in the config. There too, when that helper will send
  the config's token and the config names another server than the MCP entry's,
  the primer says so. The hook saves the control-plane base of the endpoint in
  use, the `server_url` option's or the default's, excluding `/mcp` and the
  query but keeping any proxy prefix. It also saves the mode parsed from the
  endpoint, the prompt pointers setting, the `prompt_context` and
  `prompt_recall` options as written, and whether it ran for the plugin. The
  status script reads these from `loom-install-<hash>.json` because its shell
  does not receive the install options. For an invalid endpoint it saves only
  that mark (`invalid`) and the plugin flag: the status script then reports
  `server` FAIL, setup writes nothing, `loom-brief` stops with the endpoint's
  message, the session gets no test report, and a job replay stops silently and
  keeps its job file until the endpoint is fixed.
- **loom-session-start, primer.** One `context.pack` (mode startup, the
  project's working-memory block first, the recent-runs shortlist only with
  `LOOM_CONTEXT_RUNS=true`). A new or cleared conversation whose prompts get
  the recall sends no `query`, so the server runs no memory search and no
  procedure match before a prompt exists: its `memories` section lists the
  namespace's pinned rows and then its newest, five at most (`top_k`), and
  the recall searches with the prompt as its query. Any other row reaches
  that session only when a prompt's recall finds it; a session whose recall
  abstains gets none. The prompts get the recall where the mode runs the
  memory plane, `prompt_recall` is `first` or `on`, `prompt_context` is on,
  and the hooks are the Claude Code or the Codex plugin's. Any other session
  sends a fixed query that names the project and gets the memories, decisions
  and procedures a search for it finds: a resume, a compaction and a start
  that names no source (under `first` its recall may be spent), the recall
  off, and a hand-wired client, whose `hooks.generic.json` wires no recall.
  When a new or cleared conversation (`source`
  `startup` or `clear`) is served a working-memory note that names another
  branch than `git symbolic-ref HEAD` does under `refs/heads/`, the hook asks
  the pack again without the note (`session_block: "-"`); the first answer
  stands when the second fails. A resume, a compaction, a start that names no
  source, and a note or a checkout that names no branch keep the note. Plus: the
  repository's memory tag; in an indexed
  checkout the code scope line and, with a
  `LOOM_CODE_MAP_TOKEN_BUDGET` of 100 or more, the repo map; the repository
  groups line, which names the groups that hold the repository
  (`code.index_status` `groups`: three by name, then how many more) and says
  to pass `repo_group` to look across one, also on a connection that carries
  the checkout; with a primer bundle budget (`LOOM_CODE_PRIMER_BUNDLE`, the
  Codex plugin's `code_primer_bundle`: 500 to 2,500 tokens, 0 or unset is
  off), once the files the checkout changed since the indexed commit are
  told, one `code.read` count of the repository's indexed files and, when
  they fit, one `code.read` bundle of them in one recalled-data block, less
  the changed files, which one `read locally:` line names, or else one
  sentence that the repository is over the budget or, within it, that a
  bundle cannot hold every file whole (no request in local-first mode or
  where the checkout's changes cannot be told, and no bundle when a request
  fails or the count and the bundle together outlast one request bound); a
  bundle that would take the whole text past 10,000 characters, which Claude
  Code shows only as a saved file and its first 2,000, gives way to one
  sentence naming `loom_code_read` with `prefix=""`;
  the task inbox line, which leaves out the question inboxes
  (`LOOM_TASK_INBOX_LINE=off`, which also drops the question notice); the saved-briefs line (only with
  `LOOM_SESSION_BRIEF_PRIMER=on`); the collections line
  (`LOOM_COLLECTIONS_LINE=off`); the setup line (`LOOM_SETUP_LINE=off`); for
  a wiring whose MCP entry may list the
  conversation tools, the recording line, which states the owner's Record
  conversations switch (off: `# Loom: full transcripts are not recorded for
<namespace>; turns kept for memories are still searched.`, then not to call
  the conversation tools itself); where the client's wiring applies switches
  (every wiring with a prompt hook), the switches line, which tells the agent
  to give a person who asks it not to save or recall something
  `loom: off-record` or `loom: no-recall` to type; and a once-a-day notice when
  ~/.claude.json also mounts the same server. Outside an indexed checkout the
  code line says why no index is read, as the server answered it: no
  checkout, no remote, no answer in time, a repository this Loom does not
  index, one it indexes that the session's principal is not a reader of (with
  how the namespace is joined, or that a request is pending; for a token
  created from an account, that the account is not a reader, with how the
  namespace is joined), or one whose namespace the session's token does not
  name. An index the session reads
  that is still being built, or whose first index stopped on an error, gets
  one more line with its stage and the share of its chunks embedded. These
  lines state what is and name no command; they say nothing of what a prompt
  gets, so they hold whatever `prompt_pack` and `prompt_context` say. The
  status check's `pointers` line says why a prompt does or does not get
  pointers. Where the memory plane runs and the client applies switches,
  the switches line is printed at every start: a model asked not to save
  something loads no skill that names them. The hook prints nothing where no
  part has anything to show: in code mode with `LOOM_CODE_MAP=false` or in
  the plugin's own session in an indexed checkout whose connection carries
  the checkout (the next entry), when no repository group holds the
  repository and no primer bundle is asked for, and in memory mode under a
  client with no prompt hook and no other part. The repository lookup is one
  `code.repos` and one `code.index_status` for the session: the MCP headers helper
  starts beside this hook, and whichever of the two asks second waits for
  the first's answer in the shared cache, or takes it when it is a few
  seconds old, instead of asking again (`lookupIndexedRepo` in
  lib/repo-scope.mjs). The code scope line and
  the repo map are the code plane's; every other part is memory's, the
  repository's memory tag and the team-rules line included. A session in one
  mode asks for and prints that plane's parts alone (**Modes**, above).
- **loom-session-start, repository rules sync.** Before the pack asks,
  `memory.instructions_sync` sends the Loom markers
  (`<!-- loom:<12 hex>.<8 hex> -->`) of the instruction files on the
  repository's default branch as last fetched (`git grep` on the
  remote-tracking ref of the remote that is the session's repository), with
  the clients that load each file, so the primer leaves out the memories
  those files already say. It runs in the memory plane, in a checkout with
  such a remote, and only when that branch's commit changed since the last
  sync. The pack waits for it at most 1 s. A sync that fails or does not
  finish is tried again at the next session start, and one the server
  refused, or a server without the op, a day later. Each outcome is saved in
  the tmp dir, and the client check's `repository rules` line names a failed
  one and a namespace the token reads but cannot write. Every git call is
  bounded and asks for no credential. `bin/loom-instructions.mjs` (the
  `loom-promote` skill) runs the same sync on request; under `--ci` it takes
  its namespaces from `LOOM_NAMESPACES` and its target file from
  `LOOM_TARGET`.
- **loom-session-start, repository rules offer.** At most once a week per
  repository, slot 4 of the needs-attention section says how many memories
  could become rules in the file the agent loads, and asks the agent to offer
  the `loom-promote` skill once. The count is the one a detached background
  plan saved earlier (`count_only: true`, files sent through
  `redactSecrets`), so the primer waits for no plan and the provider sends no
  request. The offer state lives in `~/.loom/config.json` under
  `instructions_offer`, per repository: an offer is made only with 2 or more
  rules counted within the last week, never within a week of the last printed
  offer, not after two printed offers with no plan since, and not after
  `loom-instructions offer off`. The background plan runs at most once a day
  while there is no fresh count, skips a repository whose remote has a
  `loom/instructions` branch (`git ls-remote`, which never asks for a
  credential, else the last fetch), and starts at once after a printed offer.
  An offer folded into `Also waiting` counts as not made and changes nothing.
  The offer is a question for the person: it gives way when the session's one
  question is taken, and a printed offer takes it. Every plugin plan of the
  repository sends `offer_shown_at`, the epoch second of the last printed
  offer (0 for none, and from `--ci`), so the ledger counts the plans that
  followed an offer. The offer and its refresh are memory-plane work: a
  code-mode install shows no offer and sends no instructions request.
- **loom-session-start, the plugin's own MCP entry.** Claude Code runs its
  plugin's hooks with `CLAUDE_PLUGIN_ROOT`, and that plugin mounts its own MCP
  entry. Its helper binds `loom_code_*` calls to the checkout's repository when
  the checkout resolves to an indexed one. The default endpoint selects the
  `plugin` profile and the `coding` toolset. With a coding toolset in a plugin
  profile that includes code, the startup instructions say how to route a
  lookup, so the checkout is one line (the code namespace, the fetch time of a
  stalled mirror, the memory tag), and no line at all where the connection
  carries the checkout: on a bound connection the server names the namespace on
  every loom_code_* call and adds the repository's tag to a save, so a session
  told either is told what it never uses. The helper records the scope it sent.
  The hook keeps explicit scope guidance unless a fresh receipt matches the
  native client process, session, complete MCP endpoint and namespace found by
  the hook. Only `startup` and `resume` can use a receipt, and only if
  `LOOM_MCP_CODE_SCOPE` is on. A cleared or compacted session keeps the
  connection it has. The hook waits briefly for a matching receipt. It still
  reports a stalled mirror with the scope line it reads with. The helper also
  sends the header `X-Loom-Tool-Loading: on-demand`. Nothing asks every session
  for a Loom call (the instruction block names the search for code the agent's
  own search misses and for a task that names no file or symbol, and the
  pre-edit read for two or more definitions the agent can name; where
  loom-prompt-pack brings the index's pointers with the prompt there is no
  block, and a search answer's pointers ask for a search only when none of
  them fits),
  so the server marks no tool schema to load up front and its startup
  instructions say nothing about the code tools (in code mode there are none);
  every tool stays listed for the client's tool search, and a Loom call costs
  one tool-search request first. The header needs a server that reads it: an
  older one keeps its own loading and its own startup instructions. An entry in
  memory mode sends neither header and binds no checkout. Where the entry lists
  memory tools (`both` and `memory` modes, also with `LOOM_MCP_CODE_SCOPE`
  off), the helper names the checkout's repository and the client
  (`X-Loom-Repo: repo:<id>`, `X-Loom-Client: claude-code`), as the primer's
  pack, the prompt recall and the file lookup do; the server then leaves out
  the memories that repository's instruction file already carries for that
  client. Code mode lists no memory tool and sends neither. Codex's fixed entry
  names the repository of its working directory, with `X-Loom-Client: codex`.
  A server that does not read the two headers ignores them. When memory is on and
  scope is unverified, the primer tells the model to pass the repository tag on
  saves: the server adds it only on a bound connection. An owned entry shows the
  recording line only when its roster is `all` or one the URL leaves to the
  server (whose default may be `all`), and memory is on. Other wiring (Codex,
  whose hooks name their client, or a hand-wired client) mounts an entry the
  hook cannot read, so its primer keeps the full scope line, the arbitration
  rules (among them the tools beyond lookups: loom_code_rename_plan applied
  through its `patch_command`, loom_code_read with `prefix`, and code.diagram
  through loom_op, whose `mermaid` is pasted unchanged), the full repository tag
  line and the recording line where their planes are on.
- **loom-session-start, collections line.** One `collection.list` for the
  session's org at each start when the toolset can read collections. When the
  token reads shared collections, a few lines list up to six (how a search
  covers them is the server's own instructions' to say), those the caller holds
  most on first, one JSON line each with the caller's role and description. When
  the caller writes one of them and the endpoint's roster permits write
  guidance, they say how `knowledge.add` writes one when asked. The names and
  descriptions are their creators' words, so the list sits inside the
  recalled-data block. An owned `assistant` entry shows no list, and a
  `readonly` one no write sentence. With no collection or no reply, the hook is
  silent.
- **loom-session-start, setup line.** In a checkout whose instruction file
  (CLAUDE.md, at the root or under `.claude/`; AGENTS.md under Codex,
  where CLAUDE.md imports it, or where Claude Code finds no CLAUDE.md)
  lacks the block the `loom-setup` skill writes, or holds one from an older
  plugin or with edits, one `Loom:` line says so and names the command, at
  most once a day for each instruction file (a marker among the tmp state
  files, which the daily sweep removes). Where this session's prompts get
  pointers (under `on`, and under `auto` where the index is the checkout's
  own repository's; under neither while the index is being built or after
  it stopped on an error; whatever `prompt_context` says) setup writes no block:
  the line says nothing of a file without one, and names a block the file
  holds as one setup removes; under `auto` only a block that is not the
  current text, or one alone in a CLAUDE.md beside an AGENTS.md with text of
  its own. Where prompts get no pointers the line names, under the same
  daily limit, a CLAUDE.md that holds
  only the block beside an AGENTS.md with text of its own: Claude Code reads
  AGENTS.md only where it finds no CLAUDE.md, so the repository's own
  instructions reach no session until setup moves the block into AGENTS.md.
  Where prompts get no pointers it also names a current block in an AGENTS.md that Claude Code leaves
  unread on this machine, with the file that keeps it unread: a
  CLAUDE.local.md or a CLAUDE.md above the checkout that does not import it.
  Where that file, or the path its links resolve to, is Claude Code's own
  CLAUDE.md under another spelling of HOME or CLAUDE_CONFIG_DIR, the line
  says so. Where prompts get no pointers setup adds the line that imports
  AGENTS.md to the root's CLAUDE.md. The block names a code tool, so the line is printed only when
  this session's own repository lookup found the checkout in an index:
  silent in memory mode and with `LOOM_CODE_MAP=false` (no lookup runs), in a
  checkout with no git remote or that no index holds, when the lookup did not
  answer, and with `LOOM_SETUP_LINE=off`. The hook reads the file and never
  writes to the repository.
- **loom-session-start, task inbox line.** One `task.counts` for the
  session's scope, cached a minute per (server, org, namespace, token); when inboxes
  the namespace owns hold tasks in triage or todo, one line names the counts
  and `task.pull`. Silent on an empty board, a 404, a 403 or a slow server.
- **loom-session-start, needs attention.** The primer ends with at most one
  `## Loom: needs attention` section (`lib/attention.mjs`), and the session
  start shows the person at most one notice. The section holds at most 3 item
  lines of at most 40 tokens each (a trailing link apart) and 150 tokens in
  all, header included; items that do not fit, and an item whose line is
  empty, are counted in one `Also waiting: …` line. When that line does not
  fit either, it takes the last item line's place, never one of the first
  slot's, and then leaves out its groups from the last slot back. The last
  slot (operator gaps, user-correction offers, native memory, ended notes, the
  capture review gap, the out-of-date gap) prints one line, its first item's; the others are counted and keep no
  marker, so a later start prints them. It counts
  inside `LOOM_CONTEXT_TOKEN_BUDGET`: a primer over the budget loses whole
  trailing lines of the pack text, inside the recalled-data block, and
  nothing else. A primer already over it without
  the section (the pack serves some sections on top of the budget) loses only
  the section's size. The first slot holds the startup pack's
  `out_of_date.items` (`lib/out-of-date.mjs`): the user's own memories of the
  checkout's repository that a merged or closed PR or issue made out of date.
  The pack is sent with `attention_slot: true` and `X-Loom-Repo`; the server
  renders each line and leaves those memories out of the pack's sections. Up to
  two print under Claude Code and one under Codex, with the pack's `instruction`
  as the slot's trailer and the rest counted in `Also waiting`; a printed one
  is the session's one question. With none listed, the pack's
  `out_of_date.gap` is a last-slot item behind the others, weekly per
  repository and cause, or once per namespace and cause where no memory could
  be checked yet. Under Codex the hook waits for `namespace.get` and the
  repository lookup and sends `attention_slot: false` when a priority-1 or -2
  notice is due, and a hand-wired client always sends false: the memories then
  stay in the primer with their label. Its other items, in this order: the
  conflicted memory rows of the namespace (one `conflicts.list` with
  `count_only`), with the review queue's link; and an operator gap the
  `GET /v1/health` answer reports, an `unavailable:` line naming the server
  setting: `extraction_queue_enabled: false` (session search over extracted
  turns), else `fake_embedding: true` (session search by meaning), each also
  a `session search` line of the client check; and, with
  capture review, the memories waiting for review (one `memory.proposals`
  with `count_only`), or, once per token, why capture review is unavailable
  in the namespace. Each is
  printed at most once a week per server, org and namespace, and the
  conflicts line sooner when the count rose; a count back at zero starts
  over. Then the person's open user-correction offers (one
  `memory.user_corrections.list` with `offers_only`, at most 1.5 s, with user
  corrections counted: **loom-session-start, user corrections**, below), each a
  line that asks the agent to ask the person whether to pin it, followed by one
  line naming `memory.user_corrections.accept` and `.decline`; an offer's line
  is printed when the offer first appears, again only when its count of
  sessions rose and its last print is a week old, and at the next start after
  `memory.user_corrections.undecline` reopened it (its `reopened_at` makes it a
  new item); one counted in "Also waiting" brings no such line. The notice, the first due by priority: a start
  that could keep no record of a session continuing an off-the-record one, at
  every such start;
  a shared namespace that
  records everyone's sessions (`namespace.get` answers recording on and
  `own: false`), with how a member deletes their own, once on this machine
  and again after each turn-on, which stamps a later
  `conversation_logging_set_at`; the personal-token notice,
  once on this machine, when recording is off and the session's token writes
  as itself in a namespace its creator owns (`own: false`,
  `own_with_personal_token: true`), and once more, naming `record_sessions`,
  when that option is turned on; with `record_sessions` on in a shared
  namespace, once, that its admin sets its recording; once per server, org,
  namespace and repository, where the server shows run presence and the code
  index holds the checkout's repository, who sees the person's active runs
  there and how to turn that off, and again when the server widens that
  audience (**loom-run, live state**); once per server, org and
  namespace where the list answers `counting: true`, that Loom counts user
  corrections there, who sees them and how to stop it; then the first due
  offer worded for the person (it can be one counted in "Also waiting"), with
  its sessions and the Memories page's link; then how many questions agents
  asked the person wait in the namespace's question inboxes (`questions-<namespace>`,
  the blocked rows the same `task.counts` read marks `for_me`, so a
  teammate's questions raise none; a server that marks no row shows none),
  with where to answer them, the Loom dashboard and, from the hook's
  `systemMessage`, `loom questions`, at most once a day; once per server, org
  and namespace, under Claude Code where the memory plane and the run ledger
  run and the namespace's Record conversations switch reads off, that the answers the
  person gives to the agent's questions in a session are recorded as
  decisions every reader of the namespace sees, and how to turn that off
  (**loom-run, asked decisions**); then the review notice for conflicted rows, at most
  once a day unless the count changed; once
  on this machine whatever the server or namespace, the `loom:` switches; last,
  the native memory notice (below). A server
  that answers no `own` shows none of the first three. Under Claude Code's plugin
  the notice is the hook's `systemMessage` and the primer its
  `additionalContext`; without a notice the hook prints plain text. Under
  Codex or a hand-wired client the notice is the section's first line,
  `Tell the user once: …`, inside its limits; there a notice of the last
  priority (the questions, conflicts, the switches, native memory) that would leave no room
  for the first slot's first item and its trailer is not shown and not
  marked, so a later start shows it. The once and weekly markers
  live under `~/.loom/state/` (directory mode 0700), so a reboot or the daily
  sweep of tmp state files does not show them again; the daily throttle's
  marker is a tmp state file. `namespace.get` is read whenever the memory
  plane runs, cached ten minutes per server, org and namespace; a cache entry
  the flusher wrote, which holds only the recording switch, is asked again.
  `LOOM_INJECT_CONTEXT=false` turns the section and the notice off with the
  primer.
- **loom-session-start, native memory.** Where the memory plane runs,
  `lib/native-memory.mjs` reads the client's own memory: Claude Code's auto
  memory (its settings files, managed settings and
  `CLAUDE_CODE_DISABLE_AUTO_MEMORY`, and the project's folder under the main
  checkout git names, `lib/main-root.mjs`) or Codex's memories
  (`config.toml`). While it is on and holds notes, an item after the operator
  gaps counts them, once a week and sooner when the count rose, and tells the
  agent never to change that setting; a note written while settings say off
  is told the same way. The notice, once per folder on the machine and again
  after a new turn-on or such a write, tells the person how to switch it off.
  A mark file per client and folder under `~/.loom/state/` holds the on and
  off times. `LOOM_NATIVE_MEMORY` `both` (else the `native_memory` option,
  else `native_memory` in `~/.loom/config.json`) drops the item and keeps the
  notice for a new turn-on or such a write after it was set. Nothing here
  writes a client's settings or notes. The hook reads neither the macOS
  managed preferences nor the Windows registry policy, which
  `loom doctor --client` reads.
- **loom-session-start, record_sessions.** With `record_sessions` on
  (`LOOM_RECORD_SESSIONS`, else the plugin option, else `record_sessions` in
  `~/.loom/config.json`), a namespace the session's person owns whose
  recording switch nobody ever set (`namespace.get` answers
  `logging_never_set: true`) gets one `conversation.set_logging` with
  `enabled: true`. The server then holds a change time, so no later session
  asks again and a turn-off made on the dashboard or by the agent stands. A
  refusal or no answer changes nothing; the next session asks again. A cached
  "never set" is read again from the server before it is acted on. With
  recording on in an own namespace, the primer tells the agent how to stop
  it when the user asks: on the recording line, or, where the toolset lists
  no conversation tool (the default `coding` one), on a line of its own.
- **loom-session-start, user corrections.** With user corrections counted
  (`LOOM_USER_CORRECTIONS`, else the plugin option `user_corrections`, else
  `user_corrections` in `~/.loom/config.json`, default on) the session start
  asks for the person's open offers and shows the counting notice
  (**needs attention**, above); off, it asks nothing and the session capture
  declares nothing. A server without the op (404), an error or a slow answer
  shows no line and no notice.
- **loom-session-start, the run id.** Under Claude Code the start adds
  `export LOOM_RUN_ID='<run id>'  # loom: session run id` to the file
  `CLAUDE_ENV_FILE` names, whose text Claude Code runs before each shell
  command of the session (lib/session-env.mjs), so the `prepare-commit-msg`
  block of `loom git-hook install` writes the run into each commit message
  as a `Loom-Run:` trailer. The id is the `LOOM_RUN_ID` Claude Code started
  with when that is a run id, as a script that begins a run and starts the
  agent sets it: the session's commits then name that run. A hook's
  environment holds none of the file's lines, so that variable is never one
  the plugin wrote. Else it is the one run.begin answered when the session's
  run state holds it, else `cc-<session id>`: the first start comes before
  any begin. It is written only when it matches the run-id pattern (letters,
  digits, `_`, `.`, `:`, `-`, at most 128), so the quoted value is one shell
  word. Claude Code names a file of the session's own, under its session id,
  so a `/clear` starts with a new file. A resume and a compaction name the
  session's file again: a start whose id is the last one the file sets
  leaves the file as it is, and any other id is appended, which replaces the
  earlier ones in the shell (the last line wins): an id run.begin answered
  since the first start, a script's id at a resume, the session's own id at
  a later resume without it. No line on Windows, under another client (Codex
  names no such file), with `LOOM_RUN_LEDGER=off`, or for a session that
  starts off the record. It sends no request.
- **loom-file-context.** After a local read of a file in the checkout and
  before Edit/Write, asks memory.for_file what Loom knows about the file (its
  files[] facet, the person's namespace and the repository's team-rules
  namespace) and injects, as additionalContext on the read's result or
  before the edit, the server's text unchanged inside a recalled-data block
  whose tags carry an id only this install can compute, and after the block,
  in the plugin's words, how to remove a wrong team rule and read rows left
  out (each only when the server's text ends with that footer). Every
  request carries the session's run in `X-Loom-Run-Id`, so the rows it prints
  are filed under the run's read receipts, and `include_taken_up: true`, so the server adds the file rules
  of the memory namespaces the person took up, which the request does not
  name: each prints inside the block on one line that names its namespace
  and author, `- Team rule (namespace "team-pay", by lee, 3 days ago) …`,
  and is `binding`. The removal guidance names where to delete: the
  team-rules namespace by name, `<the namespace its line names>` when the
  server's footer says so and the checkout has no team-rules namespace, and
  `<the namespace its line names, else "<team-rules namespace>">` when it
  says so and the checkout has one. A server that does not know the flag
  names it in `ignored_args` and answers as it does without it. The block's
  fixed text is its two tags, its note and the server's first line, which
  names the file; the note names shared namespaces only when the block holds
  a row of the team-rules namespace, and another member's row in the person's
  own namespace does not add it. The person's rows are asked for by the
  checkout's `repo:<id>` tags, the session scope's and each remote's (the
  scope's id is one remote's, and which one follows the cached index match),
  and not by the `project:` tag, so a row of another repository checked out
  under the same folder name or `LOOM_PROJECT_NAME` is not served; a checkout
  with no remote, and a folder outside git (where only an edit asks, by the
  bare file name), asks by the `project:` tag. The block costs no model
  request, and a file with no
  memory adds nothing. A read is Read's file, a Grep of one file, and in a
  shell command each file read whole or by a line range (`cat`, `sed -n`,
  `head`, `tail`, an awk NR range) or searched by name (`grep pattern file`),
  as lib/shell-command.mjs parses the command; one it cannot follow (a
  heredoc, a read piped onward, a script that opens the file) starts no
  lookup. Under Claude Code a call the code shunt refused starts no
  PostToolUse hook, so nothing is looked up for it.
  One lookup per session, agent context and file: the files shown are kept
  by their path on disk, under the subagent's id (`agent_id`) for a call a
  subagent made, so a subagent's read leaves the main agent's block for the
  main agent's own read or edit. A symlink to a file is looked up and kept
  under its own path, apart from its target. PreCompact forgets them, since a
  compaction drops the blocks. Two hooks of one turn that read the same file
  ask once: the lookup is taken with an exclusive create, and the hook that
  does not get it adds nothing. A hook gives the lookup back when it is
  over, when the launcher stops waiting for its answer after 2 s, and when
  its process exits. Only a hook the host ends during its lookup leaves it
  taken: for 10 s a read or an edit of that file then adds nothing.
  A record is handed once per session and agent context. The hook keeps
  what a context was handed, a record whole with the prompt
  (loom-prompt-recall, the main thread's) and each line of a file's block,
  and the server names the rows a block prints, each with its line
  (`printed`). After the answers, in the call's order, the line of a row
  the context holds is taken out: a record linked to two files is printed
  under the first one read where its line is the same under both, and a
  block left with no row, and no line naming rows it left out, is not sent,
  though its file counts as asked. A row's line is its file's: it says the
  state of the record's code in that file, so a record whose code changed
  in the second file is printed there. A row the server marks `binding` (a
  team row, a decision, a constraint) is never taken out: the block's
  header is what says it holds for that file. In a block sent without some
  of its rows the header's count is still the server's, of the rows it
  printed and those its closing lines count, and the sentence on what was
  compared goes when no row left says
  a code state. Before an edit a line or a record counts as held for the
  same 30 min as a file, and PreCompact forgets them with the files. A
  block from a server that names no rows is sent whole. After a read a
  file already asked about is
  not asked about again, and costs no git call and no request. Before an
  edit a file asked about in the last 30 min (LOOM_FILE_CONTEXT_TTL_MIN) is
  not asked about again; an edit lookup the server did not answer counts for
  the file's edits alone, so a read of it still asks. An empty answer counts
  as asked, except while the checkout's last repository lookup is one the
  server did not answer: the request then lacks the id of a fork's parent
  that only the server names, so the file's next read or edit asks again.
  Where the mode runs the code index, a read or an edit that asks renews
  first a repository lookup that is ten minutes old, since the team-rules
  namespace comes from it and under Claude Code only a shell read, search or
  issue search the code hook judges looks the checkout up before a shell
  command: 1 s for its first request and what is left of it, 0.5 s at
  least, for its second, ahead of the request's own bound. A
  read whose renewal and request together pass its 2 s leaves the file
  unseen, and its next read asks with the renewed lookup.
  A read's lookups are bounded: at most three files per call, asked side by
  side and given up after 1 s (the result is held no longer than 2 s
  whatever hangs: the script ends its process by then, and the launcher
  stops waiting for its answer);
  40 per session; and none after three the server did not answer. A file
  past those bounds, whose lookup was not answered, or whose answer came
  after the launcher stopped waiting for it, stays unseen, so its
  next read or its edit asks. The block's size is the server's: rows other
  than decisions and constraints within LOOM_FILE_CONTEXT_TOKENS (300), and
  decisions and constraints whole up to the server's
  `memory_for_file_whole_tokens`. Fail-open; never a permission decision.
  LOOM_FILE_CONTEXT=off disables.
  **Documents.** Under Claude Code and Codex every request for a file in
  the checkout also asks for the sections that cover it
  (`include_documents: true`, `document_token_budget` from
  LOOM_FILE_CONTEXT_DOC_TOKENS, 300, at most 2,000) and sends `X-Loom-Client`, so the server offers no section of a
  file the client loads by itself (`CLAUDE.md`, `.claude/rules/`,
  `AGENTS.md`). Another client (Cline) asks for none, nor does an edit of
  a file outside the checkout: it is asked for by its bare name, which the
  documents would read as the repository root's file. After the memory
  rows, in the same block, come the server's lines for the sections: under
  its header the nearest rows, one section's text or where to read it, each
  row's note, the line naming the rows left out and the sentence on a mark
  the branch fixes; a read of a repository's Markdown file gets its open
  marks instead. A section is printed once per agent context (before an
  edit, once per 30 min), and again when its text or its note changed. The
  hook keeps the anchored symbols of the 16 files it was answered for last,
  so before an edit it prints, in a block of its own, the server's line
  naming the section that describes each symbol, with no request: first
  the symbols the edit names, then those whose lines it changes (their
  indexed lines moved onto the file on disk by `git diff -U0` from the
  indexed commit), then the rest, at most three lines across an apply_patch's
  files, each file with its own line naming the sections left out, and
  each line once per agent context and file in 30 min. Every request sends
  the document tokens the session printed (`session_document_tokens`);
  past LOOM_FILE_CONTEXT_DOC_SESSION_TOKENS (3,000) a section prints its
  location alone, and only the edit lines of symbols the edit names or
  changes print, in their short form, at most
  LOOM_FILE_CONTEXT_EDIT_SHORT_MAX (40) a session. PreCompact forgets what
  was printed and the anchored symbols, and keeps the session's count and
  the merge bases.
  **Checkout comparison.** When the request's repository is the checkout's
  own, a section whose file the checkout holds (the row's `local_path`, or
  the repository Markdown file read, for its open marks) is compared with
  the checkout's copy, found by heading path and ordinal and hashed as the
  server splits sections (`lib/doc-sections.mjs`, held to the server's
  corpus). An equal hash prints the row as served, as does a file the hook
  does not read (missing, outside the checkout, over 1 MiB). A different one
  never prints trunk's text: an unmarked row prints its line, its pointer and
  its note; a marked one prints its line, its pointer and one of the server's
  checkout lines in place of the note. That line says the branch changes the
  section when HEAD contains the commit that marked it, or when the section
  differs from its text at the merge base of HEAD with that commit (with
  `origin/HEAD` when HEAD lacks it); it names the symbol when that changed
  copy still cites a name the mark says is gone; otherwise it says the
  checkout predates the change. When git answers neither in time, the row
  prints its note as an unmarked one does. At most four git calls a section
  (`rev-parse HEAD` once a hook, `merge-base --is-ancestor`, `merge-base`,
  `show`), each given up after 1 s, none started past the read's bound less
  250 ms (1 s before an edit), none for a row this agent context was shown
  and none once the session's document tokens are spent; the session state
  keeps the 32 newest merge bases, by HEAD and the commit or `origin/HEAD`
  they were taken against.
  When the repository's Markdown files are not documents and the checkout
  tracks Markdown the client does not load by itself (`git ls-files`, once
  per checkout and session while the notice is still to be shown), the
  server's notice is shown once per repository on this machine (a marker
  under `~/.loom/state/`): under Claude Code as the hook's
  `systemMessage`, which only the person sees; under Codex as
  `Tell the user once: <notice>` after the block, with the agent's own
  instruction on the next line. LOOM_FILE_CONTEXT_DOCS=off sends none of
  this and prints no edit line and no notice.
- **loom-file-context, other runs.** Before an edit, while the server's
  `run_intent_hook` is on (in the health answer the session start keeps for
  a day per server, `lib/run-flags.mjs`), and in every mode,
  the hook sends `run.intent` with the files of the checkout the edit
  changes (every file an apply_patch names, its moves included) that the run
  has not recorded yet, `source: edited`, and the subagent's id for a
  subagent's edit, and prints a line for each overlap the answer names: the
  same file or symbol in another active run, or a run whose code calls the
  edited code or is called by it (`lib/run-intent.mjs`). The call is the one
  the hook waits for, at most 800 ms; a timeout, an error or a 404 prints
  nothing, never refuses the edit, and the file is recorded after the edit
  instead (**loom-capture**). After two timeouts with no answer between
  them the hook stops asking for the rest of the session, and after three
  404s no hook of the session sends `run.intent`. A file is recorded once
  per run, and an overlap is printed once per run, kind and file or symbol,
  at most three lines and a count of the rest per edit. A line names the other run's person, client,
  branch and last activity, and, for a run of the session's own namespace
  that declared one, its declared intent, quoted, without backticks or line
  breaks and with its double quotes made single, cut at 200 characters. An overlap whose run the session may not
  see says only that another run touches the code, with details hidden, and
  that the repository's maintainers can see which run; a run seen only as
  presence names no summary. A file outside the checkout, a checkout with
  no remote, a session off the record or a server whose `run_intent_hook`
  is off sends nothing before the edit; with the key off, the file is
  recorded after the edit (**loom-capture**). A server whose health answer
  does not name the key, a release without run intents that would answer
  each call with a 404, gets no `run.intent` from any hook. The session
  start keeps the health answer's flags for a day, also under
  `LOOM_INJECT_CONTEXT=false`. `LOOM_FILE_CONTEXT=off` turns off the lookup,
  not the intent; `LOOM_RUN_LEDGER=off` turns off both the intent and its
  lines.
- **loom-code-shunt.** Under Claude Code the shunt judges the Read and Grep
  tools, and a shell command one of whose parts runs cat, bat, less, more,
  nl, tac, head, tail, sed, grep, rg or gh: `hooks.json` holds one handler
  per program, each the same command under a one-word `if` (`Bash(cat *)`),
  so any other shell command waits for no process. A command that runs two
  of them starts two, and one the host cannot split into parts (a `case`
  block, a process substitution, a heredoc with a redirect) starts all
  twelve, since the host then skips the `if`:
  the first claims the call with an O_EXCL file in $TMPDIR named by the
  session and the tool call (loom-code-call-<hash>.claim), and the others
  print the allow output and exit. A call with no tool_use_id is judged by
  each. Only the clients whose hook judges every shell command (Codex,
  Cursor, Copilot CLI, Gemini CLI and OpenCode) refuse a `git grep` or awk
  slice: an `if` that names more than
  the program (`Bash(git grep *)`) starts its hook for every command holding
  `$()` or backticks. Under Claude Code one starts the hook only
  beside a listed program (`git grep -n Foo a.py | head -5`), and is then
  counted as a part of a command of several parts, which is never refused.
  Each handler has `"timeout": 5`; the script ends within 4 s (a lookup the
  cache cannot answer gives code.repos 2 s and can hold the call about 3 s),
  and a host that stops it runs the call.
  A second handler of the same group starts **loom-test-limit** before a
  Bash call whose command names `pytest` (its `if`, `Bash(*pytest*)`): a
  command that names both starts both scripts.
  In a loom-indexed repo, a whole-file Read or `cat` of a file unchanged
  since the indexed commit and longer than LOOM_SHUNT_MAX_LINES (default 800) is denied with the
  file's declarations (lines, qualified name, header) from one code.outline
  call (its default kinds: functions, methods, classes, structs and the like,
  not interfaces, type aliases, enums or constants, which the denial says),
  and a one-file grep for a symbol with its definition from one
  code.symbol call, once per symbol per session. A denial needs that answer
  in full: an outline its 4,000-token budget cut short (no_full_answer,
  index_partial), no declaration or definition (index_empty), several
  definitions (index_ambiguous), no reply within 2.5 s (index_timeout) or an
  error (index_error) lets the call run, and a whole file whose lookup gave
  no declarations, answered or not, is asked about once per session.
  A Bash command of several parts (`;`, `&&`, `||`, a newline or a pipe) is
  never denied, since a denial withholds every part; its reads and greps are
  recorded as run locally, under compound_command where the same call alone
  would have asked the index, and cost no lookup. A shell command with no read,
  no search of files and no issue search in it is not judged: under every
  client but Codex the entry exits before the policy loads, and OpenCode's
  plugin lets it run unjudged, with no git call or request; under
  Codex it costs no git call while the checkout's repository lookup is
  current, and renews one that is ten minutes old (the file context then
  finds it current).
  Only a file unchanged since the indexed commit is answered: one in neither
  `git diff` from a base commit both sides hold to HEAD nor the server's
  code.changed_paths from that base to the indexed commit, and clean in
  `git status` (asked on every call). Any other file runs, as
  changed_since_index, modified or untracked; with no such base, or over
  20,000 files in the checkout's own diff or 5,000 in the server's list,
  nothing in the checkout is answered (index_base_unknown,
  base_diff_capped). An answer whose code.outline names another commit
  than the indexed one as its as_of.commit runs (index_error), and
  the next call looks the repository up again. That commit is the server's
  indexed head as it last read it (up to 30 s old, moved once an ingest
  pass has written the commit), so for a short while after the index moves
  on an answer can still carry the newer commit's lines. The committed part
  is cached in
  $TMPDIR per checkout, HEAD and indexed commit. A refusal opens with
  "Answered from the Loom code index at <sha7> instead of running <tool> on
  <path>; this is the result, not an error." and ends with "To run the
  original anyway, repeat the identical call once."; the identical call
  within 10 minutes runs (repeat_allowed), as does a whole read or a symbol
  grep that works around an answer just given. A refusal stays under 9,000
  characters, and every call it names carries namespace="<ns>".
  Fail-open; targeted reads (offset/limit, single file) and changed files
  pass. With LOOM_SHUNT_READ_CAP=<lines> (default 0 = off) a ranged Read
  whose span is longer than the cap on an indexed file unchanged since the
  indexed commit is denied too, with the declarations in those lines, at most twice
  per file per session ($TMPDIR/loom-shunt-cap-<hash of session_id>.json),
  then it passes as cap_spent. The deny text never names
  LOOM_CODE_SHUNT=off. The once-per-10-min repository lookup names
  the checkout's repo (code.repos repo=owner/name), has its own bound
  (LOOM_SHUNT_RESOLVE_TIMEOUT_MS, default 8000, of which the shunt gives
  code.repos at most 2 s) and, when it does not answer,
  is recorded as unresolved with the bound it had, never cached as
  not-indexed: retried within a minute, and at once by a hook whose bound is
  longer. A sed -n 'A,Bp' / head -n N / tail -n +A / awk NR-range slice
  of one indexed file in Bash is a ranged read under the same cap;
  tail -n N is judged as the file's last N lines.
  One policy judges every client's calls (lib/code-policy.mjs), and one
  adapter per client (lib/adapters/) reads its payload and writes its
  output: whatever fails or hangs, the hook prints the client's allow output
  and exits 0. Every read or search it judges is one event (decision,
  reason, tool, path, lines, the answer's op and trace, and what it follows)
  in the session's spool in $TMPDIR (lib/code-events.mjs). A detached
  loom-code-events-flush posts a spool to code.hook_events at 20 lines, a
  minute after its last post, at Stop and SessionEnd unless the session is
  off the record, and once it has been idle ten minutes; under OpenCode,
  whose process.execPath is OpenCode, not Node, the plugin posts the spools
  in OpenCode's own process instead (startInlineFlush), and all of them at
  its exit in one flush; each post of those flushes waits at most 2 s, and
  the exit waits for that flush and for any still running. A line leaves the
  spool only once the server stored or refused it: after a 404 the spool
  waits an hour, a chunk that got no answer, a 408, 429 or 5xx is posted
  again unchanged, and a line older than seven days is dropped. Under Codex,
  Cursor, Copilot CLI, Gemini CLI and OpenCode, whose MCP calls carry no
  session, a call of the loom_code_symbol or loom_code_callers tool an
  answer named is recorded as followed (tool_follow). An issue search
  records no event, and only Claude Code and Codex answer one. The code hook
  bundle runs in Cursor (Grok Build), Copilot CLI and Gemini CLI as
  `PreToolUse <client>`, and as `SessionEnd <client>`, which flushes the
  session's spool, and in OpenCode as the plugin module opencode/plugin.mjs,
  which gives the policy a deadline 150 ms before the call stops waiting: an
  answer the policy has only after it lets the call run, is recorded as
  index_timeout and spends no denial budget.
  `loom install --client cursor|copilot|gemini|opencode` installs those
  entries. A Cursor Grep names its path as `file_path`. A Cursor Read, a Cursor
  Shell command that names no cwd, a Copilot view, grep or rg, and a Copilot
  bash command that names a shellId are never refused: one the rules would
  refuse is recorded as observed, refusal_unverified. Such a Shell
  or bash command runs in a shell an earlier cd may have moved, which the
  payload does not name. A read of a directory or of a missing path is not
  judged.
  Under Claude Code and Codex a call of the loom_code_rename_plan tool starts
  the hook too (Claude Code: its own matcher group; Codex: the group of the
  loom_code_symbol and loom_code_callers follow, each handler with
  `"timeout": 5`). The call runs with its `changed_paths` set to the sorted
  union of the caller's list and the files the checkout changed since the
  indexed commit: the committed part the hook keeps for its other calls and
  `git --no-optional-locks status --porcelain=v1 -z --no-renames
--untracked-files=all --ignored=no` (a renamed file under both its paths),
  so the plan never edits a file that differs locally. The output is
  `permissionDecision: "allow"` with `updatedInput`, which also approves the
  call: the op is a read that edits nothing. A call that names no
  `namespace` also gets the checkout's `org` and `namespace`, since the server
  fills them from the connection only on the plugin's own entry: the plan and
  its changed files are then of one repository. The call runs as sent when
  its `namespace` or `org` names another repository than the checkout's, when
  the checkout's changes cannot be told (no base both sides hold, over 20,000
  files in the checkout's diff or 5,000 in the server's list, a `git status`
  with no answer in time), when the union is over 5,000 paths, the op's cap,
  and when the op would refuse the list: the caller's is not a list of
  strings, or one path is not repository-relative (empty, absolute,
  drive-led or with a `..` segment); it records no event.
  LOOM_CODE_SHUNT=off, local_first and `git config loom.codeShunt off` (one
  repository) stand it down; the calls then run and are recorded as shunt_off,
  and a rename plan runs as sent.
- **loom-mentor-hint.** On a loom tool result, lifts the store's one `hint`
  (and `hint_code`) out of the result and hands it back as
  additionalContext. The server limits hints to one per call and each code
  to once per session; the hook repeats that limit (six per session) and
  makes no request of its own.
- **loom-blast-radius.** After Edit/Write/MultiEdit in a loom-indexed repo,
  diffs the file against HEAD, sends its paths, hunk ranges and function names
  only (`diffHeaders`) and asks code.impact (depth 1) what the touched symbols
  reach; injects one line — callers, tests reaching the change, and co-change
  partner files this session has not touched. The same touched set is
  reported once per session. It is the one script run after an edit tool, so
  it also carries the test gate's line for the file's first edit (see
  loom-test-gate), which replaces its own count of tests where it names
  the file's test: one line per edit. LOOM_BLAST_RADIUS=off disables the radius, not that line.
- **loom-blast-radius, other runs.** After an edit that changed the file,
  while the server serves `run.intent`, the hook sends the edit's diff
  headers with the file's path (`source: edited`); the server names the
  changed symbols and answers the active runs that change them too
  (`same_symbol`), or whose code calls them or is called by them
  (`radius`): overlaps the call before the edit, which names the file
  alone, cannot answer. The hook prints a line for each such overlap it has
  not printed in this run, under the radius line: one per run and symbol.
  A `same_symbol` line says the change is made and asks the agent to tell
  its person. The runs on the same file were told before the edit. Off the
  record, with `LOOM_RUN_LEDGER=off` or in memory mode it sends no
  `run.intent`, and in a session that went off the record once, none for the
  rest of the session: the file's diff can hold a change made while it was
  off, so the report step records the file's path alone (**loom-capture**).
- **loom-capture.** PostToolUse and PostToolUseFailure record one episodic
  `observe.record` per tool call (zero-token heuristic typing, inputs and
  outputs truncated to 800 characters, the session's run id attached). Of what a
  shell command printed, and of its error text, the end is kept, from a line
  start, after `…[N chars elided]`: a test runner's verdict is in its last
  lines. The tool's answer stays the JSON it was: its short strings stay whole
  and its long ones share the room that leaves, so two long streams both keep
  their end. A long command keeps both ends, since the line that runs the tests
  comes after the script that writes a file. Every other tool's text keeps its
  start; input, output and error pass through client-side secret redaction first
  (private keys, AWS/GitHub/Slack tokens, JWTs, bearer headers,
  `password=`-style assignments: best effort, not a guarantee); Loom's own tools
  and the harness's meta tools are skipped (`LOOM_OBSERVE_SKIP_TOOLS` overrides
  the list), and a read of the same file repeated within `LOOM_OBSERVE_DEDUPE_S`
  (60) seconds is posted once. After a `loom_code_*` result it stashes the trace
  id and paths, and a later Read of a returned path or a grep reports
  `code.outcome`. After a Loom memory read it stashes the keys served, for the
  run's `recalled_keys`. PreCompact, Stop and SessionEnd post
  `observe.crystallize`. Under Claude Code the launcher hands a tool call to the
  detached process only where the script records something of it
  (`recordsToolCall` in lib/after-tool.mjs, which the script's own checks read
  too). With the memory plane that is every call but one of a tool the skip list
  names that is no Loom memory read. With the code plane it is a loom_code_*
  result and, while the session's stash file exists, a Read of a file, the Grep
  tool and a shell command that runs `rg` or `grep`; in code mode nothing else
  is handed off, so a session that asked the index nothing starts no detached
  process after a tool call. The launcher's answer errs towards the hand-off (a
  stash file whose traces have all lapsed still counts), with one bound: the
  stash file is written by the detached process of the loom_code_* result's
  hook, after that hook has returned, so a read or grep whose hook starts before
  the file is there is not handed off and its `code.outcome` is not sent. A read
  or grep sent in one message with the session's first loom_code_* call is such
  a call unless it ends well after the answer: no model request separates the
  two, and the model chose it before it read the answer. A call made after the
  model has read the answer starts a request later, and once the file exists
  every later answer's reads are handed off.
- **loom-prompt-recall.** The hook sends its request bound (`LOOM_HOOK_TIMEOUT_MS`,
  else five round trips, 3,000 to 8,000 ms) as the pack's `deadline_ms`: the
  server leaves out a section still running three quarters of it after the
  request arrived and answers with the ones that finished, so a slow section
  costs its own records and not the whole recall. The answer is inside the
  bound when the round trip and the pack's assembly fit in the last quarter;
  past it the hook adds nothing, as before. A server that does not know the
  field ignores it.
  Default `first`: one bounded `context.pack`
  (memories, decisions, procedures, the prompt as the query) on the first
  qualifying prompt of a session; `LOOM_PROMPT_RECALL=on` (or the install
  option `prompt_recall`) for every prompt, `off` for none, and
  `LOOM_PROMPT_CONTEXT=off` (the option `prompt_context`) for none whatever
  the mode (**What a prompt gets**, above).
  A prompt with a history cue (`HISTORY_CUE_RE` in `lib/prompt-pack.mjs`: "why
  did we", "what did we decide about", "last time", "in a previous session",
  "have we tried" and their kin; "why did I" and "the last time" are none)
  also asks for `conversations`, the past-session turns that hold its words,
  with `include_conversations` and `history_cue: true`, on at most three
  prompts a session, the first included (a counter in the session's tmp
  state). Its query is the prompt's request text (`searchQuery`) without the
  cue phrases. Under `first` a later prompt with a cue asks for
  `conversations` alone; under `on` a cue past the third asks for the memory
  planes only. A prompt without a cue never asks for past turns, in any mode,
  nor does one of cue phrases alone, which leaves no word to search. A cue
  qualifies the prompt for recall as a memory question does, and its
  file-linked records come whole; the code pointers and
  `loom-prompt-rows` read it as any other prompt. The turns are taken when
  `section_meta.conversations.lexical_hits` is above 0 (the server's
  word gate, whatever memory's confidence; an older server sends no count and
  no turns are added), and follow the memory planes inside the same block,
  under their own tag (`episodic.conversations`): the section's header line,
  then whole turn lines in the pack's order while the text stays within the
  cap, none the session has seen (its refs join the seen list). With no room
  for one turn line the header is left out too. The three-plane cap counts
  the memory planes only.
  The repository's test cost row, command conventions row and command cost
  row are memories
  of the namespace the pack reads and match every prompt about the
  repository. Where the prompt's session gets a row in the plugin's own
  lines (loom-prompt-rows), the request names that row's key in
  `exclude_keys`: the server's search drops it before it cuts its hits, so
  the pack's memories and decisions are the next ones and its confidence is
  over them. That is under loom-prompt-rows's own conditions: a bug report
  of a Claude Code session, in a checkout whose repository has an id, with
  the test report on; the test cost row where the session has the test
  report, the command conventions row and the command cost row on a POSIX
  host. A row that gives no
  line under them (a row whose value is not the plugin's, a test cost row
  whose file the checkout does not hold, a row whose read did not answer in
  time) is left out too. Another client, a prompt that is no bug report and
  a session with the test report off name no key. A server that does not
  know the field serves the request as before and names the field in
  `ignored_args`.
  Injects only unseen records, only when memory is not abstaining and
  retrieval_confidence ≥ `LOOM_PROMPT_RECALL_MIN_CONF` (0.5), within
  `LOOM_PROMPT_RECALL_MAX_CHARS` (1600). A memories section that cites no
  memory, which holds the line for each name of the prompt a person marked
  not an entity, gates no plane; its lines open the records, in the room
  they leave. The text is one header line,
  `Loom recall for this prompt:`, and one recalled-data block: its two
  tags, one line of note, and the records, each plane's under its tag;
  memories that answer alone are under none, and memories that show the
  reader's own write (a line with its text and no `by=`) open with
  `A memory shown with no by= is your own write.` Records are added whole, in the
  pack's order, while the text stays within the cap: one that does not fit
  is left out, and a record the pack cut after a whole one is left out with
  it. A record is cut only when it is the one record there is to give: a
  block's only record that the pack cut (one decision or one procedure
  longer than its section's budget), or the first record when none fits the
  cap. It ends at its last whole sentence, procedure step or line (at a
  word when it holds none), followed by
  `...[cut here: the whole record is under <key>]`, the key being its
  citation. A line the pack ends with the call that reads its row,
  `[cut here: <call> reads the whole record]`, is cut with that call
  instead: one key holds a row per writer and session, and the call names
  the row's. The call is the `memory.get` that names the citation's
  namespace and key, or a `#`-prefix of the key: a row with a source
  resource is cited `memory:<namespace>/<key>#<resource>`. Any other mark at
  the end of a line is the record's own text. A record's own text can pass
  for the pack's mark only when its 1,200-character clip ends exactly at a
  mark naming the citation's namespace and the record's key, or a
  `#`-prefix of the key: the call it names then reads a row of that key,
  which can be another writer's or session's, within the token's read
  scope, so it can send the read to another row of the key but reads
  nothing the token cannot. A cap with no room for that
  record's labels adds nothing. The pack lists the records that state code
  as it was before a change their own session made (the cause of a bug it
  fixed, its fix record), each with the commit that holds that change when
  its capture sent one
  (`section_meta.memories.session_changes`). For each commit listed the hook
  asks the checkout once whether `HEAD` has it in its history
  (`git merge-base --is-ancestor`). The calls run together and beside the
  event's other scripts, a second at most for all of them, and a commit not
  answered by then counts as one `HEAD` does not have: a record of code as
  it was before a commit `HEAD` has is left out, a fix record whose commit
  `HEAD` has is added as one line
  (`fixed_in=<commit>, which this checkout holds`, then what was fixed and
  the test commands), and a record whose
  commit is not known, or not in this clone, follows the records the pack
  does not list, with its `changed_in` label. A record the pack does not
  list is added as written, whatever its session changed. The pack also
  lists the code each record is linked to and was found at
  (`section_meta.memories.code_places`: `path`, `name` and
  `code_namespace`). A record with a place that is a file of the checkout,
  in the code namespace of the checkout's own repository (the shared
  repository entry's primary namespace, read from the cache and never
  looked up here), is added as one line, its key and that file, unless the
  prompt names one of its places: the path, the file name, or the last
  segment of the definition's name when it has four characters or more, in
  any letter case and not inside a longer identifier. The line counts as
  the record shown. **loom-file-context** adds the record's own line (220
  characters at most under its key) after a local read of the file and
  before an edit of it, and not for a read the code shunt denies. A record
  the prompt got with all of its text (its line holds the stored text to
  the end, not cut, restated or left as that one line) is kept as handed to
  the main thread, and loom-file-context does not print it again, unless
  it is a decision or a constraint. The hook
  asks git and the cache only when the pack lists a place, and adds the
  record whole for a prompt that asks memory, with `LOOM_FILE_CONTEXT=off`,
  outside a checkout, in a checkout with no remote or one this Loom does
  not index (`memory.for_file` follows a record's links only into the
  repository its request names), for a record no longer than the line, or
  against a server that sends no `code_places`. A decision or a procedure
  is always added whole. A sentence that
  explains a label (`unlinked`, `code_state`, `changed_in`, and the
  `(undecided)` or `(undecided, said=assistant)` label that opens a record's
  text) stays only while a line that carries the label does, and of a
  sentence on two labels each part stays by its own: with only
  `code_state=unlinked` lines left, the prompt is not told what a link's
  state was compared with. Each plane's block opens with its own sentences,
  so each part is printed once per prompt, in the first plane that keeps it.
- **loom-prompt-pack.** `LOOM_PROMPT_PACK`, else the install option
  `prompt_pack`, says `auto` (the default), `on` or `off`, and
  `LOOM_PROMPT_CONTEXT=off` (the option `prompt_context`) keeps it off
  (**What a prompt gets**, above). Off, it sends no request. Under `auto` it
  sends a prompt to the index of the checkout's own repository and to no
  other, first renewing that entry when it is more than ten minutes old; it
  looks the checkout up itself only where no lookup has answered, and sends
  no request where the last answer was that the server holds no such index.
  Under `on` it sends a prompt to whatever index the lookup matched, and
  looks up a checkout no hook has looked up in the last ten minutes. The
  lookup is one `code.repos`, which carries the hook's name and the remotes'
  owner and name, with the host of one on github.com, and for a repository
  it lists one `code.index_status`,
  which carries the organization and namespace: neither holds prompt text. A
  lookup the server does not answer inside the bound counts as not indexed
  for that prompt. The search names `llm_legs: "none"` and, for a request
  that does not read as a bug report, `rerank: "none"`, so a prompt starts no
  model call but the query's embedding, also on a deployment whose defaults
  name a reranker (`LOOM_CODE_SEARCH_RERANK_DEFAULT`) or a model-backed leg;
  the listwise pick below, for a bug report on a server that names a pick
  model, and the pick model's second call for the cause sentence after a
  pick that said `high` are the only other model calls. The hook has only the prompt's text to search with, and no
  rule it can apply tells a list that names the code a task changes from one
  that does not: the pointers are candidates.
  Per prompt in an indexed checkout, one code.search for the request (a
  `<question>`-style wrapper's contents, without sentences that only tell the
  agent how to work or answer; top 3, no bodies) and up to 3 unseen pointers,
  only when the index is not abstaining and labels its own answer low-risk
  (`retrieval_risk`, banded by the deployment's settings); with
  `LOOM_PROMPT_PACK_MIN_CONF` set, when retrieval_confidence is at least that
  value instead. An answer the pick model worded `high` or `medium`
  (**The listwise pick**, below) is not held to the label: with the variable
  unset and a label that is not low it sends its first pick alone. The search reads the request as one line, cut at 2,000
  characters. A request that holds three or more Markdown heading lines (`#`
  to `######`, then text) outside fenced blocks is a filled-in form, and the
  search reads it without those lines and without the `_No response_` lines
  of empty fields: a repository keeps the same headings in its issue template
  and in the code that writes a report for one, and the search ranks those
  first. What is left is searched when it has 12 characters and more than one
  word; otherwise the request is searched as written. A turn the host writes
  itself when a background command ends (it opens with `<task-notification>`)
  is no prompt: it starts no search and no recall.
  A request of more lines or characters goes beside the query with its
  lines, headings included, redacted the same way and cut at 20,000
  characters (`report`): the index reads the definitions a request names
  from that text, the innermost frames of a pasted Python traceback, which
  are printed last and one to a line, and the names spelled as code, except
  a class, struct or Java record, or a member function named after one, that
  a long request with a pasted block writes without an owner
  ([what a prompt gets](../../../docs/features/integrations/claude-code.md#what-a-prompt-gets)).
  A server that does not know the field reads the query alone and names the
  field in `ignored_args`. Under either gate each unit of the answer is held
  to the place test on its own, and only the units that pass, the answer's
  places to edit, are sent, one pointer per place, because the model
  re-reads the pointers on every later request: a unit that is not a place
  is not carried by one that is, and an answer with no place sends nothing
  (`places` in lib/prompt-pack.mjs). In
  Python, C and C++, TypeScript and JavaScript, Go, Rust and Java source a unit
  is a place when it is a definition (a function or method, a class, a named
  symbol); the file's leading comments and imports and its module-level code
  are not, and neither is any unit of a source file the index could not parse.
  In C#, PHP, Kotlin and Swift source every unit is a place but the file's
  leading comments and imports: their parsers cut a class into its methods,
  and the lines between them (the class's head, fields, constants and
  properties) are units of their own, as top-level code is; a file the index
  still holds as text is line windows. A unit of any other file is a place:
  a notebook, a component file, SQL, shell, configuration, and source in a
  language neither rule names (Ruby, Lua, Scala).
  A document is a place when the request asks for documentation
  or the prompt names the file: `.md`, `.mdx`, `.markdown`, `.rst`, `.adoc`,
  a change log, release notes or a README by its name (`CHANGES`, `HISTORY`
  and `NEWS` as written, `changelog`, `release notes` and `readme` in any
  letter case), and a `.txt` file of a `doc`, `docs` or `documentation`
  directory that is not a requirements, constraints or CMake file. A unit of
  another file a fix is not made in is a place only when the prompt names the
  file: a Python migration file named by its number under `migrations`, a C
  or C++ file in a directory below a directory named `external`, at any depth
  (`lib/external/zlib/inflate.h`), and at the top of the repository the
  `extern` and `release` directories, their documents too, and `setup.py`,
  `fabfile.py`, `noxfile.py` and `pyproject.toml`. Any other file under an
  `external` directory is source. A migration written by hand in SQL or
  another language is source. A file is named,
  spelled as its path spells it, by the path or a tail of two or more of its
  segments under any directory, by its base name after `./`, or by a bare
  base name that has an extension and no directory before it: `CHANGES` as a
  word names no file. A mention anywhere in the prompt counts, also in a
  sentence that tells the agent what not to edit and in a pasted traceback:
  the hook does not read which way a mention points. Naming a file
  lifts the rule on its path, not the rule on definitions. A test counts when
  the request asks for tests or the prompt names the test's file. For a request that
  asks for tests module-level code, and a unit of a source file the index
  could not parse, count too: a pytest fixture in `conftest.py` and a CI
  definition written as assignments are module-level code outside any test
  directory. The same units, among them the lines of a class outside its
  methods (the index chunks them as it chunks module-level code), count as
  the first result of a picked answer (**The listwise pick**, below). The pick
  model's candidates hold such units, and it read the request against them
  before it put that one first; a fix can be made outside any definition, in
  a setting or a class attribute. A result below the first counts as in an
  answer with no pick, a definition always and such a unit only for a request
  that asks for tests: the reply marks none of them as a pick. The hook reads
  whether a request asks for tests as the search
  ranking does: from every search term (a word or a part of an identifier) of
  a request of at most 48 terms, and from the first 16 of a longer one, so an
  issue that names a test where the fault showed does not ask for tests.
  Whether a request asks for documentation is read from the same terms: one
  of `doc`, `docs`, `documentation`, `documented`, `readme`, `changelog`,
  `release`, `releases`, `guide`, `tutorial` and `manual`, the words for
  which the search ranking lifts its penalty on documents. A request to
  change a page that holds none of them gets no pointer to a document it
  does not name. A
  test is a file under a `test`, `tests`, `__tests__`, `spec`, `specs`, `test-data`, `testdata` or `test_data` directory or with a test-style name, so source a
  framework keeps in a directory named `test` and design documents in a
  directory named `specs` count only for such a request or by name.
  **One pointer per place.** No pointer's range lies inside another's. A
  range and the ranges the answer holds inside it (a class and its own
  methods) are one place: each innermost definition the prompt names stays
  (the last segment of its name, four characters or more, as a whole word),
  else the range when the prompt names it, else the one the index ranked
  first. What is chosen so, when it is a range of more than 200 lines, gives
  way to the first-ranked definition the answer holds inside it, which is the
  part of it the search matched, so a long class the prompt names is sent as
  that method; with none inside it, it is sent as its first line, the
  definition's signature, with its length
  (`path:643 Permutation (372 lines)`).
  **The first result's file leads.** The highest-ranked place in the file of
  the answer's first result is listed first, also when that result is no place
  itself or is sent as a definition ranked below another file's. The other
  places keep the index's order, as all do when that file has no place. For a
  picked answer (**The listwise pick**, below) the first result decides:
  when it is no place no pointer is sent, and no result below the third is. The low-risk label
  says the index holds code about the prompt, not that the pointers are where
  a fix is made, and no field of the answer tells the two apart. The place
  test reads a unit's path and kind and does not tell them apart either: an
  answer that holds only other places is sent.
  A search with no semantic leg (a server with no embedding
  model, a vector leg that failed or missed its deadline) reads `medium` at
  confidence 0.5 and sends no pointer but the first pick of an answer the pick
  worded `high` or `medium`; `LOOM_PROMPT_PACK_MIN_CONF=0.5` sends
  pointers there for every answer but one the pick worded `low`. The pointers are candidates: the text never tells the
  model to stop searching. The repository lookup and the answer share one
  bound (`LOOM_PROMPT_PACK_TIMEOUT_MS`, 2,500 ms; for a bug report
  `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS`, **The listwise pick** below): when the
  lookup uses it up, no search is sent.
  **The test line.** Below the pointers of a search answer the hook adds
  the test gate's two lines (**loom-test-gate**, below) when all of these
  hold, and says nothing about tests otherwise. One of the pointers sent
  carries a definition the prompt names: the last segment of its name, four
  characters or more, is a whole word of the prompt (`checkPointer`); the
  first such pointer decides, and a pointer with no definition, or one the
  prompt does not name, is passed over. Its file is Python source outside
  the tests and in the checkout. Exactly one tracked file is named
  `test_<stem>.py` or `<stem>_test.py` for it. The checkout configures
  pytest for that test, an interpreter was found, the command is at most
  200 characters, and the prompt does not end by saying not to run tests
  (`promptCheck` in lib/test-gate.mjs). It adds no request: one
  `git ls-files`, the reads of pytest's settings files and, at the
  session's first line, of how the repository runs pytest (**A pytest
  command is the checkout's**, below), inside the prompt's bound. The same
  prompt gets the same bytes for the same commit, interpreter and options
  read; a session reads its `-n` form once.
  A session is given a test once: the hook notes it in the test gate's
  session state, so neither a later prompt nor the edit of the file names
  it again. The line is the test gate's: LOOM_TEST_GATE=off or block sends
  none.
  **The listwise pick.** For a request that reads as a bug report (twelve
  words or more, or the vocabulary of a failure, as the search reads it) the
  search carries `rerank: "builtin:pick"`. On a server that names a pick
  model (`LOOM_CODE_SEARCH_PICK_MODEL`) one call of it reads the request
  against one line for each of the first 100 ranked units and puts the
  definitions it would change first, with one word for how sure it is
  (`pick_confidence`). The hook reads that word.
  `high` (the first pick is a definition the fix changes) or `medium` (one of
  the picks probably is): at most its first 3 results, which open with the
  picks, are sent, and none
  when the first is no place to edit. `medium` does not say that much of its
  first pick; both words are held to the one rule by choice. Such an answer
  is sent at a `medium` or `high` `retrieval_risk` too, as its first pick
  alone: the risk bands the scores of the search, which ran before any model
  read the candidates, and the pick model read them against the request, so
  its word is the later reading. The reply holds the picks first and the rest
  of the search's ranking after them. No field of it names how many picks
  there are and no unit is marked as one: the count in its
  `score_explanation` text is taken before the server gives each definition one
  slot and cuts the page at `top_k`, so it does not say which units of
  the page are picks. The first unit is the one the reply proves a pick, and
  the units after it are sent only where the low-risk label, or a set
  `LOOM_PROMPT_PACK_MIN_CONF` the answer meets, admits them. An answer that
  abstains is not sent, and with `LOOM_PROMPT_PACK_MIN_CONF` set that
  confidence is a floor under a picked answer as under any other. `low`
  (probably none is): none is sent, the ranking the pick replaced included.
  No word, which is any other value of the field: the answer is sent as any
  other request's. A server with no pick
  model says none and answers with its ranking in the search's own time; so
  does one whose call failed, one whose inference gateway refused the call
  for the caller, and one that skipped the call or cut it at the request's
  deadline. A page whose first unit is not the pick's first
  carries no word either, and keeps the picked order.
  **The cause sentence.** For a reply that carries `high`, the server makes
  a second call of its pick model: it reads the request and the indexed
  text of the first three picks the reply carries and states in one sentence
  which definition is at fault and why (`pick_cause`). The hook prints it as the last line of
  the block,
  `Cause (a candidate a model wrote from the indexed code, not checked): <sentence>`,
  on one line, under the pointers of a
  `high` answer and of no other. The label is for the session: the sentence
  is a model's reading of repository code and of the prompt, and code can
  hold text written to steer that model. A sentence over 600 characters (code
  points), the most the server serves, is dropped and not cut. The model reads no fix: the
  sentence is a candidate to check, as the pointers are. It is written from
  the reply's picks and the block can list fewer of them: a pick that fails
  the place test has no pointer, a range and the ranges inside it send
  one, and where only the pick's word admits the answer only the first pick
  is listed. So the sentence can name a definition that has no pointer above it.
  A reply with no
  sentence leaves
  the block as it is: the model could not tell from the code, the call
  failed or the server's inference gateway refused it, the server skipped
  it or cut it at the request's deadline, or the server sends none.
  The server makes the call for a `high` reply at a medium or high
  `retrieval_risk` too, as it makes the pick, and the hook prints the
  sentence under that reply's pointer. With `LOOM_PROMPT_PACK_MIN_CONF`
  set, a reply under that confidence has waited for both calls and prints
  no pointers and no sentence. A reply that abstains gets no call, and
  the hook prints neither for it under either gate.
  When the call runs the prompt waits for it too, the time of one more
  model call that reads at most 6,000 characters of the request and 9,000
  of code and answers in at most 150 tokens, inside the same bound: the
  server starts it only with 2,600 ms of its deadline left after the pick,
  which with the bound at 6,000 ms is a repository lookup, a search and a
  pick that ended within about 3,100 ms, and cuts one still running shortly
  before the deadline. A call it skips or cuts returns the pointers without
  the sentence, and the bound does not move; an install that wants the
  sentence more often raises `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS`.
  A call the server cuts ends about 400 ms before the hook's bound (the
  300 ms the hook keeps back and the 100 ms the server does), where the
  same reply without the call came back with 2,600 ms or more of its
  deadline left. The reply's way back and the test line share those
  400 ms: the block goes without its test line when the bound has passed
  or its `git ls-files` does not end inside it, and a reply that arrives
  after the bound is no answer, so the prompt then gets neither the
  sentence nor the pointers the pick chose. A pick cut at the deadline ends
  as late.
  The search carries what is left of the prompt's bound, less 300 ms, as its
  `deadline_ms` (200 ms at least, and 60,000 at most, the most the server
  takes): the server skips a pick it has too little
  time left to start, cuts one still running shortly before the deadline,
  and answers with its ranking either way. Such a request's bound is
  `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS` (6,000 ms) on every server, with or
  without a pick model, and the repository lookup, the answer and the test
  line share it; the model call takes two to three seconds on a provider's
  smallest model, and the server pays for it. `LOOM_PROMPT_PACK_TIMEOUT_MS`
  does not bound such a request: an install that set it lower to keep
  prompts quick, or higher for a slow link, sets this variable too. Set
  under about 2,900 ms plus what the repository lookup and the search take,
  it leaves no time for a pick: the server starts one only with 2,600 ms of
  its deadline left, and such a request then gets the ranking with no word.
  Under Claude Code the launcher stops waiting for the hook's answer a second
  before its own exit (above): 15,000 ms where the request bound is its
  3,000 ms floor.
  Neither bound holds past that, and the server's deadline is taken from the
  variable: with a bound set above the launcher's wait, a pick still running
  then is no answer. Any other request is searched
  with no pick, under the 2,500 ms bound. The plugin has no switch for the
  pick: the server's pick model is the one switch. A request of twelve words
  or more that reports no failure asks for the pick too, and gets no
  pointers where the model says `low` of it.
  The pick was measured on bug reports of public repositories. There the
  model said `high` or `medium` of about nine reports in ten, and the first
  of its picks that is a place to edit was in a file the fix changed for
  about four in five of those: more than nine in ten on `high`, about two in
  three on `medium`. On `low` it was about one in three, and for the ranking
  with no pick about half. About three reports in ten held no word of a
  failure and were asked for the pick by their length alone. The model said
  `low` of fewer than one in ten of them, as of the others, and its `high`
  or `medium` picks were right as often; of the three it said `low` of, the
  ranking with no pick was right for one at most. Every prompt measured
  reports a change to make. A long prompt that asks for none (a question, an
  instruction about something other than the code) is not measured: neither
  how often the model says `low` of one, nor what the ranking it then
  withholds was worth. The replies were scored with no deadline, so a
  pick the server skips or cuts is not in these figures. A model may know
  those repositories: about three quarters of the pick's gain was on reports
  where the model could name the changed function with no index, so the gain
  on private code is unconfirmed.
- **loom-prompt-rows.** A prompt that reads as a bug report carries the
  lines of three memory rows of the checkout's repository: one test cost
  line, at most two command conventions lines and one command cost line,
  under the code pointers of
  `loom-prompt-pack` or alone where it sends none. A bug report is a prompt
  that hook would search and ask the listwise pick for (**The listwise
  pick**, above): twelve words or more, or the vocabulary of a failure, in a
  prompt that is no named question, no slash command and none of the prompts
  that hook skips. The script needs the memory plane and no other: the lines
  go to a session with `prompt_pack` off, to one in memory mode and to one
  in a checkout no index holds. `prompt_context` off (`LOOM_PROMPT_CONTEXT`)
  stops them, and so does the test report's switch (`LOOM_TEST_REPORT=off`).
  The script reads the prompt and sends none of it. Each row is one
  `memory.get` by a key that names the repository by the id of the
  checkout's remote: a folder outside a checkout has no row, and a checkout
  with no remote has one only where `LOOM_REPO_REMOTE` names a remote. The
  remote is the one `LOOM_REPO_REMOTE` names, where it is set, then the one
  a cached match of the code index names, where one is cached for the
  checkout, then `upstream`, `origin` and the first remote, so without the
  setting a session with a cached match and one without can read different
  rows in one checkout. The reads are sent together, and each is waited
  for at most 2,500 ms, the default bound of a prompt that asks for no pick,
  or `LOOM_HOOK_TIMEOUT_MS` where that is lower: an answer that has not come
  by then, an error and a miss print nothing. Before the first read is sent
  the script resolves the checkout's scope in its own thread: where no
  script of the prompt has done so in the process, that is git calls of
  1,500 ms at most each (one `git config` where the index's match is
  cached). Under Claude Code the launcher prints the prompt's one answer
  when the pointers, the lines and the recall have each answered or their
  wait is over: a prompt whose search has answered waits for a row's read up
  to the read's 2,500 ms bound, and the pointers are the same bytes with or
  without the lines. The row as it was read, a miss too, is kept in the
  session's state with its hash, the agent that wrote it, the key and scope
  the read named and the checkout it was read in. The state keeps one row of
  each kind, the one read last: a later bug report in that checkout asks
  nothing, one in another checkout reads that repository's row in its place,
  and the session's end writes to the key of the row kept. A read that
  failed, or had not answered within its bound, keeps nothing and is asked
  again at the next bug report. The Codex plugin and `hooks.generic.json` do
  not wire the script: a client wired by hand wires it at UserPromptSubmit
  to get the lines.
  **The test cost line.** The first line, where an earlier session stored
  what a whole run of a slow test file costs in the repository
  (**loom-test-report**, below, **The cost of a run**):
  `Test cost in this repository (measured in earlier sessions): a whole run
of <path> collects about <N> cases and takes about <S> s. A run filtered
with -k takes about <s> s. Check a change with -k selections of the cases
it affects. A whole run needs a shell call timeout of about <T> ms, more
than the default 120000 ms.` The sentence on a filtered run is printed
  where one was measured. `<T>` is one and a half times the run's seconds,
  rounded up to a multiple of ten seconds and given in milliseconds. The
  half is there because pytest's seconds leave out the interpreter's
  start, and a busy machine runs slower. The last sentence is printed
  where that timeout is over 120 s, the default of a shell call under
  Claude Code (a run over 80 s). Where the timeout is over 600 s, the
  longest a call can ask for by default (a run over 400 s), the sentence
  names that limit and ends
  `more than the longest a call can ask for, 600000 ms` in place of the
  default (`renderCost` in lib/test-cost.mjs).
  **The timeout of a whole run.** A session that starts the whole run with
  no timeout has the call moved to the background when the default is
  reached, and then spends model requests waiting for the run and reading
  its output. Under Claude Code, hooks/loom-test-limit.mjs gives such a
  call the timeout the line named (`callLimit` in lib/test-cost.mjs): its
  answer is the call's own input with `timeout` set, and no permission
  decision. A call is changed when the session's prompt kept the row in
  the checkout the session's folder is in, the row's timeout is over 120 s
  and no more than 600 s, the command starts a pytest
  run in the checkout that names the row's file with no node id and no
  option that selects cases (`runsWhole` in lib/test-gate.mjs), the call
  is not started in the background, and the call has less: its own
  `timeout`, or with none the session's default (`BASH_DEFAULT_TIMEOUT_MS`,
  else 120 s). A call is never given less than it had, and none is given
  more than the session's calls can ask for (`BASH_MAX_TIMEOUT_MS`). Other
  commands may stand before the run and after it, and the run may name
  other files: such a call may still outlast the timeout, and is moved to
  the background when it does. What the hook does not read: a run that
  reaches the file through its folder (`pytest tests/`, a bare `pytest`)
  or names it by a path relative to a folder below the checkout, a command
  that spells the runner `py.test` (the handler starts for the text
  `pytest`), a run that stands after a `docker`, `podman`, `kubectl`
  or `ssh` command, a run under a launcher the reader does not know
  (`time`, `coverage run -m`, `uv run -m`, `pipenv run`), a run whose
  own command starts with a shell keyword or an opening brace
  (`if …; then pytest <file>; fi`, `{ pytest <file>; }`; one after `;`,
  `&&`, a pipe or a line end inside them is read) and a run written
  straight after `(`, `;`, `&` or `|` with no blank between
  (`(pytest <file>)`). What it reads too
  widely costs that call a longer timeout and nothing else: quotes and
  heredocs are not read, so a command that only holds the run's text is
  given the timeout, as is one whose selection is in `PYTEST_ADDOPTS`
  or that leaves the file out with a pattern of `--ignore-glob`;
  the file is matched by the end of its path, so a run after a `cd` into
  another folder, or of a file with the same path in a checkout below
  this one, is taken for the row's file. The answer carries the call's
  own input, so where another PreToolUse hook rewrites the same call the
  host uses one answer and the other's change is lost. In auto mode the
  host may refuse a call whose input a hook changed and have the model
  issue it again. The hook reads the
  session's state and sends nothing. It runs where the memory plane does,
  as the script that reads the row, and `LOOM_TEST_REPORT=off` stops it
  with the line. The Codex plugin and
  `hooks.generic.json` do not wire it. namespace.audit leaves reads
  of the row's key out of its exact-key count (`exact_key_store` from rule
  version 3) and the mentor out of the agent's exact-key reads
  (`HOOK_READ_KEYS` in server/memory/domain/namespace_shapes.py), so the
  read brings neither the namespace-health line nor the mentor's
  `recall_by_key_only` and `reads_miss` hints; an older server counts it
  in both. The line is made of the row's path and numbers and never of its
  text: a value that is not the stored sentence prints nothing. Nor does a
  row whose whole run is under 60 s, or whose file the checkout does not
  hold. It needs a session that has the test report.
  **The command conventions lines.** Below that line, or first where there
  is none, the same prompt carries a line for each pair of a program and a
  flag that the repository's command conventions row hands (**loom-record,
  command conventions**, below), two at most:
  `Command conventions in this repository (counted in earlier sessions, from
the first that added the flag): of the <R> sessions that ran <program>, <C>
first ran it without <flag> and then added that flag to a <program> command
they had already run; none had the flag on its first <program> run.` The
  last clause reads `<F> had the flag on their first <program> run` where
  some did, with `its` for one (`renderFlag` in lib/command-flags.mjs). A
  pair is handed when the row names its flag by its word, three sessions or
  more converged on it, and more converged on it than had the flag on their
  first run. A pair counts 30 sessions at most, so those that converged are
  a tenth or more of the sessions that ran the program. The counts start at
  the first session that converged on the pair, and the line says so. The
  two pairs with the most converged sessions are printed. The line gives
  counts and no instruction. The row is a `memory.get` by key of its own,
  and the reads share one resolution of the checkout's scope. The line
  is made of the row's program, flag and counts and never of its text: a
  value that is not the stored sentence prints nothing. namespace.audit
  leaves reads of the row's key out of its exact-key count
  (`exact_key_store` from rule version 4) and the mentor out of the agent's
  exact-key reads, as with the test cost row (`HOOK_READ_KEYS`); a server of
  an earlier release counts it in both, one a session and checkout. The
  lines need a Claude Code session on a POSIX host, with or without the test
  report.
  **The command cost line.** Below those lines, or first where there are
  none, the same prompt carries one line for the two entries of the
  repository's command cost row (**loom-record, command cost**, below):

  ```text
  Command cost in this repository (measured in earlier sessions). A shell call that ran `cargo test` can take about 310 s; it may need a timeout of about 470000 ms, more than the default 120000 ms.
  ```

  A call names the timeout it may need where that is over the default, one
  and a half times its measure, and ends
  `more than the longest a call can ask for, 600000 ms` where no call can
  ask for it. A call the row holds only a timeout for reads
  `ran past a timeout of <ms> ms.` (`renderCall` in lib/command-cost.mjs).
  The line gives measures and no instruction, and no call's timeout is
  changed for it. The
  row is a `memory.get` by key of its own, sent with the other two, and the
  line is made of the row's parts and never of its text. A read of the row
  drops the calls the session noted before it: they are another
  checkout's. The reads of its
  key are left out of namespace.audit's exact-key count and of the mentor's
  exact-key reads by a server that knows the key (`HOOK_READ_KEYS`); a
  server of an earlier release counts it in both, one a session and
  checkout. The line needs a Claude Code session on a POSIX host, with or
  without the test report.

- **loom-session-switch.** Codex and the generic wiring: applies a prompt's
  `loom:` switch to the session record. Codex cannot block a prompt, so the
  answer goes to the agent as context (`promptSwitchAnswer` in
  `lib/run-hook.mjs`, which Cline's prompt hook calls too): the agent's
  line, then "Reply with this line, word for word, and nothing else" (a
  prompt that is only a switch), "Do not carry out the user's prompt"
  before that (an `off-record` that could be kept nowhere) or "Start your
  reply with this line" (one with more text), then the person's line.
  While a session is off, every other prompt tells the agent not to call
  the Loom tools: Codex runs the tool hold only once it is trusted, and
  the generic wiring has none.
- **loom-tool-hold.** Claude Code, Codex and Cline: denies a Loom MCP tool
  call while the session is off the record, or no session record can be
  read, with "Off the record: not sent to Loom. …". Under Codex the status
  check warns when a Loom tool ran (a PostToolUse hook marks it) and the
  hold has not run since. Cline's PreToolUse hook runs it for a Loom MCP
  tool and cancels a denied call, which ends the agent's turn.
- **loom-run.** The run ledger. The first prompt opens a run (goal = the
  prompt, run_id = cc-<session_id>, cx- for Codex; when run.begin answers
  another id, it is kept in the session's run state and every hook uses it;
  the SessionStart primer and the first prompt's recall run before that answer,
  so their context.pack exposure rows carry the derived id, or on a resumed
  session the previous run's id; a begin that timed out or hit a 408, 429 or 5xx is asked
  again on the next prompt with the same id, and closed at SessionEnd if it was
  never answered; any other 4xx is final for the session); every prompt is also
  appended to the turn journal, which clients without a parseable
  transcript read. Under Claude Code the prompt does not wait for the begin,
  and a tool observation sent before the answer carries the derived id as
  well: the hook writes the begin's body to the session's run state and the
  detached process asks it. A SessionEnd that comes before the answer, or
  before that process has started, asks the begin itself and closes the run:
  a process that starts after it asks nothing, and an answer that arrives
  after it is dropped. SessionEnd closes the run with the last
  assistant text, `outcome: none` and the recalled keys, awaited and then
  exited at once; the hook never claims which memories were used. Started
  by a host the script bounds each request at 1.5 s, inside the budget a host
  gives the event; in loom-record's detached process nothing waits for it,
  and a request has the hooks' bound.
- **loom-run, live state.** The begin carries the checkout's repository
  (`repo`, the origin's host, owner and name, as the headers helper names
  it), branch, HEAD and its merge base with `origin/HEAD`, and its
  `presence`: `on` only where the server shows run presence
  (`run_presence_scope` in its health answer, `maintainers` or `readers`),
  the person left it on (`LOOM_RUN_PRESENCE`, else the plugin option
  `run_presence`, default on), the session is on the record and a session
  start already showed the presence notice for this repository and that
  audience (**loom-session-start, needs attention**); else `off`. A notice
  shown for the maintainers does not cover the readers: a server that widens
  the audience leaves presence off until the next start shows the notice
  again. Presence is what the server shows of the run outside its namespace:
  the person, the agent, client and namespace, the branch, files and
  symbols, the state, check results, the number of open questions and PR
  numbers, and for a run linked to their PRs its start, outcome and
  requirement ids, never its goal, summaries, replies or commands. Once the begin is answered, `run.progress` reports the
  run's live state: at each prompt the turn open, at a wait
  `waiting: permission` or `asked_in_session`, at Stop, at an interrupt and
  at an idle prompt the turn ended, and after a tool call what the call did
  (`last_action`, from `lib/run-progress.mjs`: `ran pytest`,
  `edited app/models.py`, never an argument). A report after a tool call
  goes at once when it clears a wait or follows a turn's end, else at most
  once a minute; deciding that reads one file and runs no git. A report
  that is due looks the checkout's root and remote up once, and
  loom-capture's observation of the call uses the same lookup. At Stop the
  report adds the branch, HEAD and merge base, and, where the namespace's
  Record conversations switch reads on as last cached, the reply's first
  sentence as `doing`, at most 300 characters, redacted. The turn and wait
  live in the session's `run-progress` state: only a process the host
  started writes it, every write is stamped above the last stamp, and the
  report carries the stamp as `signal_seq`, so the server drops a report
  that arrives after a newer one. Off the record a report carries the turn
  and wait alone. The MCP headers helper sends
  `X-Loom-Run-Id: cc-<session_id>`, which the server reads over MCP only on
  an assistant connection; Codex's MCP connection names no session, so its
  SessionStart tells the agent the session's run id instead, and where to ask
  a question it cannot decide alone: in the conversation while a person
  attends it, and with `question.ask`, passing the id, only in a headless
  run; where CI or agent mode says no person attends, to ask with
  `question.ask`.
- **loom-run, asked decisions.** Under Claude Code, the PostToolUse of an
  AskUserQuestion call is due a report at once, and beside that report
  loom-capture sends one `decision.record` for each question of the call the
  person answered, at most four (`lib/asked-decisions.mjs`): the question as
  the scenario, the chosen label or labels (a multi-select answer, which the
  host joins with `, `, is every label it names), else the words the person
  typed, as the outcome, the other options as alternatives, and the chosen
  options' descriptions as the reasoning, each redacted and cut to the
  decision's bounds; `category: question`, `stage: decided`,
  `answered_via: in_session` and the session's run id. The body names no
  person: for a run the caller's own sign-in began, the server records the
  run's person as the one asked and the one who decided; for any other run it
  records the decision without them and names `answered_via` in
  `ignored_args`. The decision is the namespace's (`user_id` and
  `session_id` `-`): every reader of the namespace sees it, also while the
  namespace records no conversation, and a namespace erasure removes it while
  a user or session erasure does not. It is keyed by the question's text
  alone, as an answer from the dashboard is: the next answer to the same text
  in the namespace, from any session, revises it, and it settles a later
  `question.ask` of that text from the same person's run that offers the
  label chosen. It is sent only where the memory
  plane runs, the run ledger runs, the session is on the record and
  `LOOM_CAPTURE_ASKED_DECISIONS`, else the plugin option
  `capture_asked_decisions`, leaves it on. While the namespace's Record
  conversations switch last read off, at any age, or was never read, it
  waits until a session start told the person once in that server, org and
  namespace (**loom-session-start, needs attention**): the detached process
  that sends it prints nothing. The payload this reads is
  `tests/fixtures/hook-payloads/claude-code/ask-user-question-answered.json`,
  written to the AskUserQuestion tool output the Claude Agent SDK documents
  (`answers` keyed by the question's text), not captured from a session.
- **loom-run, checks.** After a shell call, loom-capture's report carries
  the checks the call ran (`lib/run-checks.mjs`), at once, also inside the
  minute. A summary line in the last 4,000 characters the call printed names
  one by the tool that printed it: pytest's `1 failed, 12 passed in 0.52s`
  (a count line with no time, as other test runners print, is none),
  vitest's `Tests 3 passed (3)`, ruff's `All checks passed!` or
  `Found 2 errors.`, mypy's last line, unittest's `Ran 4 tests in 0.1s` with
  the `OK` or `FAILED` after it. ruff's lines count only where a part of the
  command starts ruff (`ruff`, `uv run ruff`, `uvx ruff`,
  `python -m ruff`): Biome ends a failing check with the same
  `Found 2 errors.`. A pytest or vitest line that counts no test that ran,
  only skipped, deselected or warnings (`3 deselected in 0.01s`), or says
  `no tests ran`, is `skipped`. A command that only reads (`tail` of a
  saved log, `cat`) is no check, whatever it prints: each read would report
  an earlier run again. A command of the exit-status table is a check whose
  result is the call's exit status: `go test`, `cargo test`, `npm test`,
  `pnpm test`, `yarn test`, `bun test`, `vitest`, `jest`, `tsc`, `eslint`,
  `biome check`, `biome ci`, `biome lint`, `make test`, `make lint`,
  `make check` and each prefix `LOOM_CHECK_COMMANDS` names (comma-separated,
  1 to 80 characters each). The command and a prefix are both read past a
  leading `VAR=value`, `time`, `npx`, `bunx`, `pnpm exec`, `uv run` or
  `poetry run`, so the prefix `npx playwright test` names the check
  `playwright test`, which `playwright test` runs too. A redirect
  (`2>&1`, `> lint.log`) is skipped anywhere in the command. A program
  named alone and asked only its version or help or `--init`
  (`tsc --version`) runs no check, and neither does `make` given a second
  target (`make lint typecheck`), whose status is both targets'; an
  option, its value or a variable (`-j 4`, `V=1`) is no target. The status
  is the command's last list part's, so the table is read there alone, and
  only where no pipe or `&` takes the status (`go test ./... | tee log` and
  `go test ./... &` are none) and the host tells a pass from a failure. A
  failure after `&&` is recorded only where the parts `&&` joins before it
  only set up (`cd`, `export`, `source`): when `npm ci && npm test` fails,
  `npm ci` may be what failed. A pass after `||` is not recorded:
  `git diff --quiet || make lint` passes without running `make lint` when
  the tree is clean. Claude Code runs PostToolUseFailure for a
  non-zero status, so its PostToolUse is a pass; another host's call counts
  only where its result carries an exit code, since a failure event alone
  (the generic wiring's) would record a run's failures and never the pass
  that ends them. Codex hands the hook the output text alone, so under Codex
  only summary lines are checks. Only a call that ran a check by these rules
  is reported at once: where neither a summary line nor the status tells how
  a call ended, it waits for the minute, even where its command starts a
  test runner (`pytest -q | head -5`, `go test` under Codex). A command that
  did not end in the foreground is none: one sent to the background, moved
  there or ended at its timeout, or interrupted. A check's name never
  carries the command's arguments. Its command is redacted, then cut to 300
  characters from the part that runs the check; its summary line is read
  before redaction and sent redacted, at most 300 characters; its id is the
  call's `tool_use_id` and its place, at most four a call. Each check also
  goes to the session's `run-checks` log in the temp directory (readable by
  you only), and SessionEnd sends the newest 50 again with run.complete
  under the same ids, which the server stores once; the close stays within
  60,000 bytes by leaving out the oldest. A report or close the server
  refuses because its new check ids would take the run past its limit of
  them (`RUN_CHECKS_LIMIT`) goes again without its checks. Off the record no
  check is sent or kept.
- **loom-run, commits.** After a shell call that did not fail (one that
  ended outside the foreground counts), loom-capture's report carries what
  it did to the repository (`lib/run-code.mjs`), at once, also inside the
  minute. The command's parts are read from their program on: a
  `git commit` (past git's own options, such as `-C`, `-c` and
  `--no-pager`), a `git push` and a `gh pr create` or `gh pr new`, each in
  the directory a `cd` before it, git's `-C` or Codex's `workdir` puts it
  (a `cd` the shell would expand, such as `cd ~/x` or `cd "$DIR"`, and a
  `--git-dir` or `--work-tree` call are not read; a Git Bash `/c/work`
  is `C:/work` on Windows). After a commit the hook reads HEAD back, never
  git's output: its full sha, the branch HEAD is on, its subject, redacted
  and then cut to 200 characters, and its committer time, with the branch
  and HEAD as the run's. A commit is sent only when the checkout's
  committer (`git var GIT_COMMITTER_IDENT`, the identity a `git commit`
  there takes from git's config and the hook's environment) or an address
  the command's git calls name (`-c user.email=…`, `-c committer.email=…`
  or a `GIT_COMMITTER_EMAIL=…` before `git`) made it since the run began:
  Codex tells no exit status, so after a `git commit` that made nothing HEAD
  is an older commit, or another person's a pull brought in. An identity
  set only in the agent's shell, such as an `export` in an earlier call, is
  not seen. After a push the report carries the commits HEAD holds that
  the run's start does not (the HEAD the begin reported), at most 50, made
  by those committers since the run began and not on `origin/HEAD`, which
  leaves out others' work a rebase, merge or pull brought in. After a pull
  request is opened, the number of the last pull request address the call
  printed, when its repository is the run's, with the head branch the call
  names (`--head` or `-H`, a fork's `owner:` dropped, redacted and then
  cut to 200 characters), else the checkout's, which also stands for a head
  the shell works out (`--head "$(git branch --show-current)"`,
  `--head "$B"`) or an empty one. That branch is the run's live branch
  until the next report that carries the checkout's (a Stop or a commit).
  The run's repository prefers an `upstream` remote, so on a fork checkout
  one opened on the fork is not sent. The plugin reads no pull request's
  body. A commit or push in a checkout of another repository is not sent: a
  checkout other than the session's is the run's repository only by its
  own remotes, whatever `LOOM_REPO_REMOTE` names. Each git read takes at
  most 200 ms, and `git log` runs with
  `--decorate=short --no-show-signature`, whatever the user's config sets.
  SessionEnd sends the same range again with run.complete, of the
  checkout's committer alone; a close that first asks its begin again reads
  it inside that begin's deadline, keeping 300 ms for the close, and with
  less than 100 ms to read sends no range. A run begun by an older plugin
  kept no start and gets no range; a session that went off the record gets
  none either, since the range could hold a commit made while it was off,
  and sends after a commit only one made after it was last back on the
  record, in a later second than its return (none while the session record
  cannot be read). While it is off no commit or pull request is sent.
- **loom-run, store writes.** run.complete's metadata carries `store_writes`:
  `{client, loom, native, harness}`, how many times the agent saved to Loom
  (a Loom memory write tool, or `loom_op` naming one), how many native memory
  files it edited (MEMORY.md, the folder's index, aside), and how many native
  files the client wrote itself (new or changed since the session started,
  with no edit of this session's agent). That last count also takes in
  another session's edits to the same folder (linked worktrees share Claude
  Code's, and Codex has one for all projects) and the agent's shell writes,
  and memory.health's total counts such a file once per session open when it
  changed. A count that cannot be known is null: all three without the
  session's log, `native` and `harness` when the folder cannot be located,
  `harness` without the snapshot or when the folder holds more than the scan
  reads, and Codex's `loom` until its hooks saw a Loom tool.
  `lib/store-writes.mjs` keeps two tmp state files per session, both
  written by a new session's start, a fork's included, which Claude Code
  starts as a resume under a new id (a resume or compact of the same
  session writes none, so a session that has none stays no data): the
  native folder's file list (`loom-native-snap-<hash>.json`, from session
  start's one read of the folder) and a log whose header names the folder,
  with one line per counted call (`loom-store-writes-<hash>.log`), appended
  after a tool call by loom-record under Claude Code and by loom-capture
  under Codex. Every tool call refreshes both files' times, so the
  stale-state sweep removes them only after a day without one. A failed
  call and a call made while the session is off are not counted, and a
  session that ever went off the record sends no counts. Counting reads
  file times and sizes and sends nothing; `LOOM_RUN_LEDGER=off` turns it off.
- **loom-validate-gate.** Collects the memory keys this session wrote
  (assistant tool_use blocks naming memory.set / update / update_by_id /
  apply), asks namespace.validate for a report scoped to exactly those keys,
  and blocks the stop once per distinct key set with the error and warning
  findings that name them, plus each check's remedy. info findings never
  block; the second stop on the same keys passes. LOOM_VALIDATE_GATE=off
  disables.
- **loom-namespace-health.** Once per session, one namespace.audit over the
  last day (sample_limit=0); a critical finding gives the agent one line
  naming the codes and /loom-optimize, as a block-once reason at a Stop.
  Under Claude Code the detached process of the session's first prompt asks
  and keeps the verdict in the session's state file, and the first Stop that
  finds it tells it with no call of its own; a Stop that comes while the
  audit is unanswered passes, and a later one tells, so a session whose only
  Stop comes before the answer is not told. A Stop that finds the ask older
  than twice the request bound with no verdict (the detached process died:
  a live one looks the checkout up and then answers or gives up inside one
  bound) asks in place. The verdict is the namespace's last day as of that
  prompt. A wiring that starts the script at Stop only (Codex, a hand-wired
  client) asks on the first Stop and waits for the answer. Later stops make
  no call.
  The same script carries the session's one capture-review line (below),
  which needs no call: at a Stop that tells no verdict, an interactive
  session (not agent mode, not CI, not `claude -p`) whose question is still
  free and whose reply does not end in a question, after 10 turns or a commit
  since the session began, gets the line the session start left. It runs with
  `LOOM_NAMESPACE_HEALTH=off` too.
- **Capture review.** Off by default; `LOOM_CAPTURE_REVIEW` (on or off),
  else `capture_review` in `~/.loom/config.json`, else the `capture_review`
  plugin option turns it on. On, `loom-session-memory` sends
  `proposed: true` with each `memory.set_from_messages`, so in a namespace
  that is the person's own the server holds what it learns until they keep
  it. At the session start, in such a namespace, one `memory.proposals` with
  `count_only` gives the waiting count: the primer's needs-attention line,
  the person's notice, and the one line the session's Stop may carry (the
  offer from 3 waiting, a last offer for memories dropped in 3 days, the
  switch to the person who corrected what Loom saved, or the way to stop
  holding after two offers left). `bin/loom-memories-waiting.mjs` lists,
  applies, undoes and switches, run by the loom-memory skill's "Review"
  section. `~/.loom/capture-review.json` keeps, per server, org and
  namespace, whether the namespace is the token's own, the last list and
  when an offer was made.
- **loom-test-gate.** Names the test of a changed file where the file has
  one of its own, and, where the install asks for it, holds the stop of a
  session that ran no test since its last code change. It names the test
  when the file changes: after a Bash or
  PowerShell command (and, through loom-blast-radius, after an edit tool)
  it takes the dirty paths the call named or targeted that were written
  since the session's first row and asks code.test_gate about each one not
  asked about yet this session (`adviceFiles`, `adviceLines` in
  lib/test-gate.mjs; at most four per call; a comment-only change is not
  asked about). For a file whose answer holds a test that passes every
  check below it prints two lines as additionalContext on that tool
  result: `Loom test for <file>: <command>`, then what the index knows of
  the test and, for a pytest command, what the checkout proves of the
  command. A file
  with no such test gets nothing: no list of other tests the index
  reaches and no changed definition named as having no linked test. A
  test is named by its path without a command in one case, under "The
  checkout proves the runner". The checks:
  - **The test is the file's own.** It is the one tracked file named after
    the edited file (`sameStemTest`: `test_<stem>.py` or `<stem>_test.py`
    for Python, `<stem>_test.go`, `<stem>_test.rs`, and
    `<stem>.test.<ext>` or `<stem>.spec.<ext>` for TypeScript and
    JavaScript; a stem of three characters or more, not `__init__`; two
    such files name none), a test a coverage run measured executing the
    change, or the edited file itself when it is a test. A test the index
    reaches through a call chain, the test map or another definition of
    the file is not named: on recorded sessions those were other modules'
    tests more often than the file's.
  - **The checkout proves the runner** (`provenRuns`): the index derives
    `pytest <path>` from a test file's name, and a repository with its own
    runner fails that command at set-up, so a pytest command needs
    pytest.ini, .pytest.ini, pytest.toml, .pytest.toml, a conftest.py,
    a `[tool.pytest…]` table in pyproject.toml, `[pytest]` in tox.ini or
    `[tool:pytest]` in setup.cfg in the test's
    folder or one above it, up to the checkout's root. Without them the
    line gives no command. Where the root holds a file of tox, nox or
    make (`otherRunner`: tox.ini with a `[tox]` or `[testenv…]` section,
    noxfile.py, or a Makefile with a target whose name starts with
    `test`; a make assignment such as `tests := a` is none), it names
    the test by its path and says what was found (`renderNamed`):
    `Loom test for <file>: <test path>`, then what the index knows of
    the test and ``No command is given: the checkout configures no
pytest for it, and its tox.ini has a `[tox]` or `[testenv…]`
section.`` The words claim no more than the match: what the file
    runs is not read, so a target named `testdata` counts. Where the
    root holds none, nothing is sent.
  - **The command can be copied.** An interpreter was found for a pytest
    command (`checkoutPython`), and the command is at most 200 characters.
  - **The person did not rule the run out.** The latest prompt does not end
    by saying not to run tests (`declinesTests`); the transcript is read
    for that only when there is a line to send. The prompt is read without
    the client blocks that open it, such as an IDE's open-file block, and a
    shell line typed at the prompt, its output or a background task's
    notice is not a prompt. The file then stays unasked, so its next change
    after a prompt that takes that back gets the line.

  **A pytest command is the checkout's.** `pytest <path>` is printed as
  `<python> -m pytest <options> <path>`, each part read from the file
  system with nothing started (`pytestOptions`). A read that
  finds nothing leaves `<python> -m pytest -q -rf <path>`.
  - `-q -rf`, with which the output ends in one
    `FAILED <file>::<test>` line per failing test and the totals (the
    line says so), only where the settings file pytest reads for the test
    sets no `addopts` (`pytestAddopts`: the first of pytest.toml,
    .pytest.toml, pytest.ini, .pytest.ini, pyproject.toml, tox.ini and
    setup.cfg, with its section, in the test's folder or one above it;
    a TOML list or string and an ini value over several lines are read,
    and an ini file's `addopts:` as its `addopts =`).
    Where the repository set options the line adds none to them.
  - the repository's `-n` form, where pytest-xdist is installed for the
    interpreter and `addopts` does not set the workers itself. Installed
    (`hasXdist`): `xdist/__init__.py` is in the `site-packages` of the
    virtualenv that holds the interpreter (`pyvenv.cfg` two folders above
    it), or of the installation the interpreter's file resolves to. The
    form (`parallelForm`): the first pytest command with `-n auto` or
    `-n logical` (or `--numprocesses`) in CLAUDE.md,
    AGENTS.md, CONTRIBUTING.md, CONTRIBUTING.rst, README.md, README.rst,
    Makefile, tox.ini, noxfile.py and pyproject.toml at the root, then in
    at most 20 files of .github/workflows by name, each read 256 KB deep.
    A number of workers is not copied: it is the count of the machine the
    command was written for. The `-n` has to be the pytest command's own:
    the words between `pytest` and it are options, their values and
    paths, so the `-n` of another program on the same line is not read
    (`workers`). A command the repository does not run is passed over:
    one with a comment marker before it on its line (`#` at the line's
    start or after a space and not before a digit, `<!--`, a leading `;`,
    or a leading `..` on a line with no `::`), and one a sentence rules
    out with `not`, `never`, `no`, `cannot`, `avoid`, `without` or a word
    in `n't`. The word is read anywhere before the command on its line,
    whatever ends a sentence there (``Do not use xdist here. `pytest -n
auto` deadlocks.``, ``Never run tests in parallel (xdist etc.) with
`pytest -n auto`.``); in a Markdown or reStructuredText file, also on
    the lines above it in the command's sentence and before a code block
    the sentence introduces with `:`, at most 1,024 characters back; and
    in what the sentence says of the command after its code span, up to
    the next clause (``Never use `pytest -n auto` ``,
    `` `pytest -n auto` is not safe here``). So a word on the command's
    line that belongs to another sentence leaves `-n` out too (``This is
not hard. Run `pytest -n auto`.``). A prohibition in a sentence that
    ended on a line above, in another list item, or in other words, is
    not read. A name that is no regular file is not opened. The line
    names the file:
    `CLAUDE.md runs pytest with -n auto.` Both are read at the session's
    first line for the checkout and kept in the test gate's session state.

  A file is asked about at its first change only, so a function
  changed later in it is not named; one the server gave no answer for is
  asked about once more. A test is named once per session, at edit time or
  with a prompt (**loom-prompt-pack**, above), and not when
  the call's own command runs it in this checkout (`runsHere`): a pytest
  command that names the file, whatever its other options and wherever
  they stand (`pytest -n auto <path>`, `pytest <path> -x`), does; a run of
  a part of the file (`pytest <path>::test_one`, or one with `-k`, `-m`,
  `--lf`, `--last-failed`, `--sw`, `--stepwise`, `--deselect`, `--co`,
  `--collect-only`, `--setup-only`, `--setup-plan`, `--fixtures`,
  `--markers`, `--cache-show`, `--help` or `--version`), a path that is
  the value of `--ignore` or `--ignore-glob`, a run in a
  container and a command that only prints do not. The line costs no model
  request.
  A shell command that only reads wrote no file, so it starts no git
  process and asks nothing (`readsOnly` in lib/shell-command.mjs: every
  part of it, across `;`, `&&`, `||`, `|` and line ends, starts a program
  that writes no file, such as `grep`, `cat`, `ls`, `sed` that only prints
  by line number or pattern (`-i`, BSD's `-I` and `--in-place` cut to any
  length edit in place), `sort` and `tree` without `-o`, `find` without
  `-delete` or `-exec`, or a reading `git` subcommand without `--output`,
  and nothing is redirected to a file; a substitution, a subshell, an
  escape outside single quotes, a `$"` string, a test run, an interpreter,
  `awk` and any other program count as a write). Under Claude Code
  `loom-record` then loads no test gate. A file changed out of the hooks'
  sight (a formatter run that names no file) is named at the next command
  that names it and may have written, not at a read of it.
  A call that names no
  unasked dirty file costs one git call and no request; in a checkout the
  shared cache says is not indexed, no git call either.
  At Stop the gate does nothing unless the install turns it on: the
  `stop_test_gate` option, or LOOM_TEST_GATE=stop (the variable outranks the
  option). A held stop costs the session at least one more model request and
  the time of a test run, so it is the person's choice; under Claude Code
  `loom-record` loads no test gate at a Stop without it. Turned on, with
  uncommitted changes this session made in a loom-indexed
  repo (dirty paths the transcript shows an edit tool targeted or a shell
  command named, written since the session's first row; a tree left dirty
  before the session gates nothing; in a Codex rollout the calls read are
  `apply_patch` and the shell tool under each name `rolloutShell` takes,
  in either holding mode), it sends the change's paths, hunk
  ranges and function names only (`diffHeaders`) to code.test_gate for its
  obligations and blocks the stop once per distinct change with a reason
  naming them: the tests and the definitions a coverage run measured
  unexecuted. A definition the index links no test to is named beside the
  tests ("the index links no test to") and holds no stop by itself. The
  reason names every test of the answer, with a command only for a runner
  the checkout proves it uses and by its path otherwise ("no known
  runner"); with LOOM_TEST_GATE=block it names the command
  the index gives, since only a run of it passes that stop. With LOOM_TEST_GATE=stop a stop passes, and asks the server nothing, when
  the transcript holds a shell command that starts a test runner and
  finished no earlier than the newest write among the changed code files,
  documentation and prose left out by name
  (`testedSince`, `lastCodeChange`): the command's text is read for a
  runner's name only, not for which tests ran or how they went, so a run
  that failed, was piped or ran between `git stash` and `git stash pop`
  in the same command passes, in a Claude Code transcript or a Codex
  rollout; a pop in a later command rewrites the changed files, and that
  stop is held. A runner is one of the programs the README lists, or the
  repository's own, started and not read: a script named `runtests`,
  `run_tests` or `run-tests`, or `bin/test`, as the command's first word or
  handed to an interpreter, and a package's test function called inside
  the quotes of a `python -c` script. With no transcript it holds
  no stop.
  With LOOM_TEST_GATE=block nothing is printed at edit time, and a Claude
  Code stop passes only when its transcript already answers the ask to run
  the named tests (`runAnswered` in lib/test-gate.mjs); a Codex rollout
  answers nothing there.
  LOOM_TEST_GATE=off disables both; `advise` is the default spelled out,
  for a session of an install that holds stops; LOOM_TEST_GATE_DEPTH sets
  hops (1-3).

- **loom-test-report.** A session that pipes pytest into `tail` sees the
  totals and not why a test failed, and runs the tests again to read it. So
  the plugin has pytest write a result file on every run of the session
  and adds a digest of it to the result of a test command whose output was
  cut (lib/test-report.mjs). The hook sends no request, and nothing of the
  digest is stored in Loom; what a slow whole run of one test file cost is
  stored at the session's end (**The cost of a run**, below).
  - **The option.** At SessionStart, in a checkout that configures pytest
    (`configuresPytest` in lib/test-gate.mjs: one of pytest's settings
    files with its section, or a `conftest.py`, at the root or in `tests`
    or `test`), the hook creates the session's result file, empty and
    owner-only, in the temp folder (`loom-pytest-report-<hash>.xml`) and
    adds one line to the file Claude Code names in `CLAUDE_ENV_FILE`. Claude
    Code reads that file once and runs its text before each shell command
    of the session (checked on Claude Code 2.1.334). The line appends
    `--junitxml=<the file> -o junit_family=xunit1` to
    `PYTEST_ADDOPTS`, after the options the variable already holds, and
    only where the command can write the file and the file is the user's
    own and no link (`[ -w ]`, `[ -O ]`, `[ ! -L ]`): pytest opens the path
    as it is, and would write through a link another user left at the
    name. `xunit1` is the family pytest's `record_property` and
    `record_xml_attribute` fixtures accept: with a result file in the
    default family a test that takes one warns, and fails where the
    checkout turns warnings into errors. The line sets no other variable,
    and no hook rewrites a command or runs a test. With a result file set,
    pytest names it in one line of its summary
    (`- generated xml file: <the file> -`, 60 to 110 characters by the
    temp folder's path) on every
    run that is not quiet (`-q`), a passing one too. The line is written once
    per session: the hook also runs at a resume and after a compaction, and
    leaves a file that holds the session's line as it is.
  - **Where no option is added.** On Windows; under a client that names no
    `CLAUDE_ENV_FILE` (Codex, whose plugin does not wire the script); with an
    invalid MCP endpoint, where the hooks stop before it; where the checkout's
    `addopts` or the `PYTEST_ADDOPTS` the session started with names a result
    file (`--junitxml`, `--junit-xml`) or turns the pytest plugin that writes
    one off (`no:junitxml`); where the temp folder's path would need quoting. A
    command the client runs in its sandbox cannot write the temp folder, so the
    line adds nothing to it and pytest runs as it would without the plugin.
  - **The digest.** After a Bash command that starts a test runner (the
    test gate's `startsRunner`), whether it exited 0 (PostToolUse) or not
    (PostToolUseFailure, which Claude Code runs instead), the hook reads the result file only when a
    run wrote it since the session last saw it (its modification time or
    size changed), so a command that ran no pytest prints nothing. It reads
    at most 2 MB: a larger file gets no digest, and its first 4,096 bytes
    are read for the run's cost. It prints nothing where the
    visible output already names a reason (one of pytest's `E` lines, or
    `FAILED` or `ERROR` summary lines with their messages, none of them cut:
    pytest cuts a summary line's message to 80 columns in a pipe and ends
    it with `...`), where no test failed and where the file is not a whole result file. Otherwise it
    prints, as additionalContext on that tool result, the totals, then at
    most three groups of failures that share a message, the most frequent
    first: the count, the message as one line cut at 200 characters, the
    group's first test (`classname::name`) and, where one is a file of the
    checkout and no installed package's, the last `path:line` of its
    traceback. An error at collection is a group, named by the last of its
    `E` lines. The digest is at most 700 characters, says how many groups
    it leaves out, and is redacted (`redactSecrets`) before it is cut.
  - **What it does not tell apart.** A command that runs pytest twice
    reports the last run. A run whose command line names a result file of
    its own keeps it and gets no digest; that file is written in the
    `xunit1` family, whatever the settings file says, unless the command
    names one (`-o junit_family=xunit2`). A pytest that a test starts
    inherits the option and writes the file before the outer run does.
    A settings file in another folder than the root, `tests` or `test` is
    not read: where its `addopts` names a result file, the session's option
    replaces it, since pytest reads `PYTEST_ADDOPTS` after a settings file. A
    run started by a command that reads as no test runner, or in the
    background (`run_in_background`, whose tool result comes before the
    run ends), writes the file unread, and the next test command's result
    carries its digest. So the digest names the run as the session's last
    pytest run, not as the command's.
  - **A pytest that refuses the option** (one started with
    `-p no:junitxml`) ends with `unrecognized arguments` and exit status 4.
    The hook reads a refusal from a command that names `-p no:junitxml`
    as an option (a command that only mentions the name turns nothing
    off), since the refusal's text ends in a blank line and a
    command that cuts its output to the last line shows none of it; and
    from visible output that names `unrecognized arguments` with the
    session's file, for which the launcher loads the script after any
    Bash command, a test runner or not. Where a Makefile, tox, nox or a
    script passes `-p no:junitxml` to pytest and the command cuts its
    output, neither tells: each run ends that way until one shows its
    output. The hook removes the file, which is what the line checks
    for, notes the refusal in the session's state, and says so once: no
    later command gets the option, and no later start of the session (a
    compaction, a resume) sets the report up again. The answer tells the
    session to run the command again if it ended that way, since the
    option does not reach a command run in the sandbox.
  - **The file's end.** The launcher removes the result file at
    SessionEnd, by its path, and keeps a refusal's note for a resume. One
    left by a session that did not end is removed with the other state
    files a day after its last write; so is a running session's, which
    then gets no option and no digest, and so is a refusal's note, after
    which a start of that session sets the report up again.
  - **The cost of a run.** A session that does not know what a whole run
    of a data-driven test file costs runs it to check a change where a
    selection of its cases answers in seconds. Where the memory plane is
    on and session memory is not switched off, the hook notes what a shell
    command's pytest run cost when the command holds one pytest run,
    started in the checkout, that names one test file and nothing else to
    run (`fileRun` in lib/test-gate.mjs): the case count and the seconds of
    the report's first `testsuite` (`runCost`, read from the file's first
    4,096 bytes, also for a file over the 2 MB bound). The session's
    private state keeps, for each of eight files, the costliest whole run
    of two cases or more in which no case failed (a file of one case has
    no selection smaller than itself), and the case count and seconds of
    its last 15 runs filtered with `-k`. The eight are the file with the
    costliest whole run, which is what the session's end stores, and the seven
    others run last. A run that skipped more than a tenth of its cases is not kept: it
    ran where the cases skip, and took less. The skipped cases are the ones
    pytest's last line counts, where the command's output shows it. The
    report counts an expected failure (`xfail`) as skipped too, and a run
    that outlived its shell call has the report alone: such a run of a file
    where more than a tenth of the cases are expected failures is not kept.
    A run pytest ended before its last case is noted as nothing: at a
    failure limit (`-x`, `--maxfail`), at an error during collection, at an
    interrupt or at `pytest.exit`. Its last line and its report count the
    cases it got to, and the line pytest prints above the last one says so
    (`!!!! stopping after 1 failures !!!!`, `!!!! KeyboardInterrupt !!!!`).
    Where the command cut that line from its output (`| tail -1`), or the
    run outlived its shell call, the run is counted with the cases it got
    to.
    A run of another part of the file (a node id, `-m`, `--lf`, `--sw`,
    `--deselect`, which may run every case), a run that only collects or
    prints, and a command with two pytest runs or two paths are noted as
    nothing (`fileRun` in lib/test-gate.mjs). So is a run that anything
    follows in its command but `tail`, `head`, `grep` and `echo`, a
    redirect of the run to a file aside (`onlyRuns`): a runner started after
    it (`&& make test`, `; tox`) writes the result file and prints the last
    line. So is a run that a command stands before which may start pytest
    too, after which the run may not start, or beside which it runs
    (`make test || pytest <file>`, `python edit.py && pytest <file>`,
    `sleep 600 & pytest <file>`): the result file and the last line may then
    be that command's. What may stand before the run is `cd`, `export`,
    `source` and `.` (`onlySetsUp`), or the commands of a session that edits
    and then checks in one shell call (an inline script, `git diff --stat`,
    `sed`). After such commands the run is noted as nothing in the seven
    cases that follow; `startsNoRun` reads the first five.
    First, the text before the run names a test runner (`startsRunner`),
    holds `pytest` or `py.test` in any word (`.pytest_cache`,
    `pytest.ini`), or holds something that ends the shell where a command
    fails: `exit`, `errexit`, or a `set` with `-e` among its flags, as
    `set -e` and `set -u -e`. A build tool with `test` after no letter
    further on in its command counts as a test runner there, inside a
    word too and whatever stands before it (`BUILDS_TEST`):
    `make install test` runs the tests, and `npm install test-utils`,
    `make run-testsuite` and `go build ./internal/testutil/...` count too.
    Second, `&&`, `||`, `&`, a pipe or a parenthesis stands before the
    run's own command, not `;` or a line's end. After `&&` or `||` the run
    waits on what the command before it returned. After `&` or a pipe it
    always starts, and that command runs beside it: what it prints and
    writes may come after the run's. One of `&&`, `||`, `&` or a pipe at
    the end of the last line before the run that is no comment joins the
    run to that line's command too, a comment after the operator aside
    (`edit &&`, then `# check`, then the run). So does one at the end of
    a line that holds `<<`: `git apply <<'P' &&` joins the run after the
    patch to `git apply`. Where a heredoc ends is not read, so a line of
    an inline script's text counts too. So does one at the end of a line
    that starts with `#`, which may be the end of a quoted argument.
    Third, the shell does not read the `;` before the run: a backslash
    stands before it, or a `#` that starts a word stands before the run
    on its line, ahead of the line's first quote
    (`git diff --stat # then; pytest <file>` holds a comment and no run).
    Quotes are not read, so a `#` after one may be an argument's, as in
    `sed -i '5a\  # note' src/parser.py`, and a comment that starts there
    is not told apart.
    Fourth, the run and what follows it close a parenthesis they did not
    open, or hold an odd number of `"` or of `'`: the run is in a group
    that waits on an earlier command (`edit && (git diff; pytest <file>)`),
    or it may be the text of a quoted argument
    (`git commit -m "fix; pytest <file>"`). Quotes are counted, not
    paired: one apostrophe after the run refuses it
    (`git diff --stat; pytest <file> -q; echo "it's done"`), and a quoted
    run is not told where a quote of the same kind stands inside a later one
    (`git commit -m 'fix; pytest <file>' && echo "it's in"`).
    Fifth, a `&` puts the run in the background, alone or with what reads
    its output (`tail -5 out.txt; pytest <file> > out2.txt 2>&1 &`): the
    call does not wait for the run, so a last line its output shows may
    be one a command before the run printed (`BACKGROUND`). The `&` of
    `&&`, `&>` and `|&` puts nothing in the background.
    Sixth, the word `cd`, `pushd` or `popd` stands before the run anywhere
    but as the one `cd` that starts the command, outside a group
    (`MOVE_WORD` in lib/test-gate.mjs). Further on, the word may be the
    text of a heredoc (`cat > run.sh <<'E'`, `cd pkg`, `E`, then the run)
    or a move by another spelling (`"cd"; pytest <file>`). A group ends
    before the run (`(cd pkg && git stash -q); pytest <file>`).
    Seventh, the text before the run holds the word `ssh`, `docker`,
    `podman` or `kubectl` with a blank after it, in a set-up command's
    value too (`ranHere`):
    what follows one may run elsewhere, so
    `docker compose up -d db; pytest <file>` is noted as nothing.
    A list that ended before the run decides nothing:
    `git stash pop || true; pytest <file>` is a run. The text before the run
    is not read for an open quote or parenthesis: an inline script holds its
    own. A script that starts pytest under another name is not told apart,
    nor is a command put in the background earlier in the call
    (`./check.sh & sleep 1; pytest <file>`), nor a shell that ends another
    way (`exec`). Quotes are not read, so a `|`, `;`, `&`, `<`, backquote or
    parenthesis inside one counts as if unquoted: a run piped into
    `grep -E "passed|failed"` and one with
    `-k "parse and (empty or nested)"` are noted as nothing. So is a run
    with no `-k` among its words whose last line counts deselected cases: a
    selection the words do not show left cases out, one in `PYTEST_ADDOPTS`
    or the settings file. A run that outlived its shell call shows no last
    line, and such a run is counted as a whole run with the cases it ran. A
    whole run started with xdist workers (`-n`) counts with the seconds it
    took: the row does not say how its run was started, so a session that
    runs the file only in parallel lowers a row that a serial run made. The
    word after a long flag is a second path where the flag takes no value
    (`--no-header tests`), so a run with such a word that names a Python
    file or a folder is noted as nothing too. The file is the one the
    command names, from the payload's folder and the command's one `cd`,
    where it is there. A run after a move the hook does not follow is noted
    as nothing: a second `cd`, `pushd`, a `cd` with no folder
    (`cd; pytest <file>` runs in the home folder), a `cd` in a subshell that
    closed, or a `cd` to a folder written with anything but letters, digits
    and `._/-` (a quoted or escaped name, an option, `$`, `~`).
    The report is the command's when the command's visible output shows
    pytest's summary line with the cases, the failures and the seconds the
    report holds, the seconds within a second or a twentieth of them, and
    the report's first case is in the file the command names: a run the
    option did not reach writes no report, and the one read after it is an
    earlier run's, which the seconds of two short runs do not tell apart.
    Nor does the line where a command before the run printed it:
    `tail -5 out.txt; pytest <file>` shows the last line of the run that
    wrote `out.txt`, and where its own run outlives the call, the report
    read with it is that earlier run's too. That report was written before
    the command's own run began, and a run that ended in its call wrote the
    report when it ended (`pytest_sessionfinish`), before pytest printed the
    summary. So for a run that a command which is no set-up stands before,
    or a comment line, which is read as one, the report is the command's
    only when it was written no more than 10 s before the hook read it
    (`OWN_REPORT_MS` in lib/test-cost.mjs). A command that is the run alone
    prints no line but its own, and its report has no such bound. Neither
    has the report of a run with only `cd`, `export`, `source` and `.`
    before it: it is taken as the command's own, whatever a file that
    `source` or `.` read printed. The first case is in the file where its
    `file` attribute names it from pytest's root. A case that a data-driven
    suite reads from a data file names that file, which is no Python file:
    it is in the file where its `classname` is under the file's module
    (`ofFile` in lib/test-cost.mjs). A case pytest collected from a data
    file itself has that file's path as its `classname`, with `/` turned
    into `.` (`tests.test_big.cases.yaml` for `tests/test_big/cases.yaml`):
    it is not in the file. Nor is any such case where a folder of the test
    file's name, less `.py`, stands beside it. The summary is pytest's last
    line, whatever it counts (`8000 deselected in 1.20s` and
    `no tests ran in 0.01s` too), read without the colours of a pytest told
    to colour its output. A run whose output shows no such line may not have
    ended: one that outlives its shell call writes the file after the hook
    ran. It is kept as the session's pending run, with the time its command
    returned. Any other report the hook reads is the pending run's when its
    first case is in the pending run's file and the run that wrote it began
    by that time, and no run's otherwise: pytest began it at the time the
    file was written less the seconds of its `testsuite`, and a run that a
    later command started, by any launcher and whether or not a hook ran for
    that command, began after it. A run of the file that something else
    started while the pending run was in its call, such as a script in the
    background, began before that time too: its report, read with a command
    that is not that run, is counted as the pending run's. So is the report
    of a pytest that a command before the pending run started in the same
    call and that ended after the call returned
    (`./check.sh; pytest <file>`, where the call times out while the script
    runs): the 10 s bound is on a report read with its command, and this one
    is read later. So is the report of a run that an earlier call left
    going, in the background or past its timeout, and that is no file run
    (two paths, a node id, a mark): it left no state and began before that
    time, and where its first case is in the pending run's file and a hook
    reads it before the pending run's own, the pending run is counted with
    the cases and seconds of what it ran. The launcher reads the report once
    more at SessionEnd, before it removes the file, without reading a token.
    A run put in the background at once returns before pytest began, and is
    not counted. Nor is a run that outlives its call after a command that
    printed an earlier run's last line
    (`tail -5 out.txt; pytest <file> | tail -5`): its output shows a last
    line, so the run is not kept as pending.
    A run with no last line in sight is not kept where the report read
    with its command is of its file and no pending run's: the run wrote it
    in its call, and the command cut the line (`| head -30`,
    `| grep FAILED`). That report is counted for no run. Where an earlier
    run of the file left the report unread and the run itself outlived its
    call, the run is not counted. A run that is kept takes the place of a
    pending run of another file, whose report is then no run's. One of the
    other kind of the pending run's file, whole after `-k` or `-k` after
    whole, drops both, since the pending run's report would be counted as
    the later run's. A run that lost its place may still write its report:
    the state keeps the time by which it had begun (the time the replaced
    run's command returned, or the later run's where both are dropped), and
    a report of a run that began by then is no later pending run's. A run
    that ended in its call with no last line and no
    report, such as one whose pytest refused an option of the command, is
    pending like an open one, and drops a later run in the same way.
    The session has one result file, read at two points: by this hook
    after a shell command that starts a test runner, and by the launcher
    at SessionEnd. The launcher runs after every tool call and reads the
    file after no other. Where the session's next pytest run ends before
    the hook has read the file, that run's report replaces the pending
    run's, which is then not counted. The SessionStart hook runs again
    after a compaction
    and empties the file: a pending run that ended before the compaction,
    with its report not yet read, is not counted either.
    At SessionEnd `loom-session-memory` hands one `memory.set` to the
    flusher, beside the session's turns or alone where they are not sent,
    where the session ends in the checkout of the row a prompt read last,
    a miss included, and its runs say something the row does not
    (`revised`). With no row, the costliest whole run is stored when it
    took 60 s or more. The row's own
    file is revised by the session's whole run of it when that is more than
    a quarter and two seconds away from the stored seconds, down as well as
    up, and by the middle of its filtered runs that ran fewer cases than the
    whole file, when the row has no such time or one more than a quarter and
    two seconds away. Another file takes the row with a whole run of 60 s
    or more that is over a quarter longer than the row's file takes, and
    any such run takes a row whose file the checkout no longer holds. The key is
    `repo:<id>/test-cost/pytest`, one row a repository in the session's
    namespace, tagged `repo:<id>`, `source:<client>` and `pytest-cost`, with
    `files: []`, so that no file's memory serves it,
    `source_class: "external"`, and the test file as its one entity, so that
    no model is asked to name the row's entities. The tag is not
    `test-cost`: the mentor counts a write whose tag holds the word `test`
    as one about tests, and from one such write advises an agent that made
    no tracker call to ask the tracker (`tracker_unused`). The value is one
    sentence, which names the repository by its tag because recall can serve
    the row in another repository of the namespace:
    `In the repository tagged repo:<id>, a whole run of <path> collects
about <N> cases and takes about <S> s; a run of it filtered with -k takes
about <s> s.` The write revises the row the session read (`if_match_sha256`),
    under the agent that wrote it, and is create-only (`absent`) after a
    miss, so it replaces no row the session did not see; a value that is
    not that sentence is left as it is. It names the key, the scope and
    the repository id of that read, kept in the session's state: the
    checkout's scope is not resolved again at the session's end, where it
    may name another remote, whose key no prompt of the checkout reads. A
    session none of whose prompts read the row stores nothing, and
    neither does one that ends in another checkout than the one whose row
    it read last.
    What leaves the machine is the file's path in the checkout, the case
    count and the seconds. A path that holds a character outside letters,
    digits and `._/-`, is over 160 characters or is changed by the secret
    redaction is not sent, and neither is a file that is gone by the
    session's end or one git does not list in the checkout, tracked or
    untracked (one `git ls-files` at the session's end, 1,000 ms at most):
    a file of a worktree or a submodule under the checkout is another
    checkout's, and one git ignores is not the repository's.
    `loom-prompt-rows` prints the row's line for a bug report (**The test
    cost line**, above). `LOOM_SESSION_MEMORY=off` stops the note and the
    write, and a session in code-only mode notes, stores and prints nothing.
    With `prompt_context` off no prompt reads the row, so the session prints
    no line and stores nothing; `prompt_pack` off changes none of it. At
    SessionEnd `loom-session-memory` removes what the session noted and the
    row it read from the session's state, whatever it stores. In a session
    that stays open they go with the other state files, at any session's
    start a day after their last write. The row is written when a bug report
    reads it and not again: once it is gone, the session stores nothing
    unless a later bug report reads the row again. The runs go a day after
    the last one was noted. A session whose report state went that way
    (**The file's end**, above) reads no row, prints no line and notes no
    run.
  - LOOM_TEST_REPORT=off, or the `test_report` option set to false, stops
    all of it from the session's next start.
- **loom-record, command conventions.** A repository can need a flag on a
  command that nothing in it names, such as a type checker that must be run
  without its incremental cache. A session that does not know runs the
  command, reads a result it cannot use, and runs it again with the flag.
  The launcher counts such flags from the session's shell commands, with no
  model call (lib/command-flags.mjs). It reads the command of every Bash
  PostToolUse and PostToolUseFailure itself, where the session's shell
  commands are counted (`countsRuns` in lib/test-report.mjs, which the
  launcher asks first, to leave the library unloaded, and
  `loom-session-start` asks at the session's start). They are counted where
  its prompts are told, with LOOM_TEST_REPORT not off, in Claude Code on a
  POSIX host (`conventionsOn`), where a prompt can read the row, with
  `prompt_context` not off, and where its end can store them, with the
  memory plane on, LOOM_SESSION_MEMORY not off and a credential: with the
  code pointers off, in memory mode and in a checkout no index holds too.
  Any other session notes no run, and its start writes no state. One with
  LOOM_SESSION_MEMORY off still reads the row at a bug report and keeps its
  copy; one with `prompt_context` off, the memory plane off or no credential
  reads none. The session needs no test report. The reader refuses a shape
  it does not know: a missed convention costs nothing, and a wrong line is
  read by every later session. The lists named here are written out in the
  feature page
  ([command conventions](../../../docs/features/integrations/claude-code.md#command-conventions)).
  - **A call that is not read.** No run of a call is read where it holds a
    backquote, `$(` or `$'` outside single quotes, a `$"` outside quotes, a
    backslash outside quotes or before a double quote inside double quotes,
    a quote left open (`unquotedText` in lib/shell-command.mjs), a backslash
    at a line's end anywhere, a parenthesis or a brace outside quotes, a
    `${` or a `$[` inside quotes too (the quotes inside one nest), a `[`
    outside quotes that is joined to unquoted text before it (`[[`, `$[`,
    `a[1]`: the `||` and `&&` inside a test, an arithmetic form or a
    subscript join no commands), or a `|` at a line's end, whose pipeline
    goes on in the next line (`OPEN_PIPE`). Nor is one with a shell keyword
    as a word of a simple command (`KEYWORDS`), wherever it stands
    (`echo done` too): the commands of a loop or a condition are not the
    call's own. Nor is one with the word `cd`, `pushd`, `popd` or `chdir` in
    a simple command (`MOVES`), but for one `cd` that starts the call: `cd`
    and one plain path, ended by `&&`, `;` or a line end (`LEAD`). A later
    one may not have run (`make && cd pkg`), and the word changes the folder
    wherever it stands: after another word (`builtin cd pkg`), in quotes,
    behind a `&` (`sleep 9 & cd pkg`), before a redirect (`cd>log pkg`) or
    in a pipeline, where it may change no folder. Nor is one with a lone `&`
    after a `cd` that starts it: a list in the background runs in a shell of
    its own, and its `cd` with it. Nor is one with a here-document whose
    word is not a plain word, alone or in one pair of quotes, whose body has
    no end line, or whose `<<` stands inside quotes or after a `#` that
    starts a word on its line, or on a line that ends inside quotes. But for
    the backslash at a line's end, these shapes are looked for outside the
    call's comments and the bodies of its here-documents.
  - **A run.** The lines of a here-document's body and comments are left
    out. A run is a simple command of the call, which is cut at `;`, `&&`,
    `||`, `|` and line ends (`splitOutsideQuotes`). A later stage of a
    pipeline is no run. A simple command that holds `&`, `<` or `>` outside
    quotes is no run; a redirect between descriptors (`2>&1`) or to
    `/dev/null` is passed over (`NO_FILE_REDIRECT`), inside quotes too,
    where a blank takes its place in the word. A simple command of more than
    24 words after its variable assignments is no run.
  - **The folder.** A run is noted where its folder is in the checkout of
    the row the session read. Its folder is the payload's `cwd`, or the one
    the `cd` that starts the call changed to. A run in another checkout
    under that one is not noted: a folder that holds a `.git`, and every
    folder below it, is a submodule's, a worktree's or another clone's
    (`own`). The payload's `cwd` is the session's folder before the command
    or after it. So after a `cd` to a relative path both the `cwd` and the
    path from it are the checkout's own, and the run's folder is named by
    the two (`place`).
  - **The program.** The program is the first word after the variable
    assignments. It is a bare name of 40 characters at most, or the module
    of `python -m` or `pypy -m`, where the interpreter is named by its bare
    name, with or without a version, and `-m` is its first word. A path is
    no program, so a script named by its path never is one. A name with a
    dot is no program either: a module named with one is a file inside a
    package (`PROGRAM`). Nor is a name every JavaScript object has, such as
    `constructor` (`counted`). A module with no dot is a program wherever
    its file lies, at the checkout's root too: the command does not say
    where. A word that starts another command, an interpreter that is
    given a script and a module that runs one are no programs
    (`OTHER_COMMAND`). An interpreter or a wrapper that is not on that list
    is a program, and a flag after the script it runs is counted as its
    own. A program that acts outside the checkout, moves or writes the
    files its operands name, or runs what a file of recipes names, is never
    counted (`OUTSIDE`). The programs of `READ_PROGRAMS` in
    lib/shell-command.mjs are left out by their names, whatever their
    arguments.
  - **The flag.** A flag is a word of the run that is two dashes, then a
    lower-case letter, then lower-case letters and digits in parts joined
    by single dashes, 5 to 40 characters. A flag written with its value
    (`--name=value`) and a short flag are no flags. Nor is a flag of one or
    two letters (`--lf`): it is an abbreviation, and no word of `REFUSED`
    can be read in it. A flag is counted as added only before the run's
    first bare word and before a lone `--`. A bare word starts with no dash
    and holds no dot and no slash: it can be a subcommand, or the command a
    wrapper runs, and the flags after it are that one's. A run that holds
    the flag's word after that still carries the flag (`entry`). A flag
    whose word holds one of `REFUSED` is never counted. Such a flag forces
    or confirms, destroys or rewrites, turns a trial run into a real one or
    back, skips, narrows or weakens a check, reaches outside the checkout,
    waits for a person, or only prints what the program is. A test holds the
    feature page's lists to the library's. `OUTSIDE` and `REFUSED` are the
    whole of that rule: a flag of a program that is on neither list can be
    counted, whatever it does. A flag followed by its value is counted only
    where an earlier run held that value as a word of its own; the value is
    never kept.
  - **What a session counts.** A session had a flag on its first run when
    its first run of the program carries it. It converged on the flag when
    its first run does not carry it, a run that carries it where it is
    counted as added has an earlier run with the same words but for the
    flag's word, and from the first run that carries it more than half of
    its runs of the program carry it (`sessionCounts`). Runs are compared
    by a hash of their folder and their words: the same words in another
    folder are another command. The folder is the payload's `cwd`, or the
    absolute path a `cd` named. After a `cd` to a relative path a run is
    the same as another only after the same `cd` from the same `cwd`. The
    state holds the program's name, the flag's word and those hashes, and
    no other text of a command. It holds the session's first 32 programs
    and the first 48 runs of each.
  - **A program whose first run is unknown.** The session may have run a
    program in a shape that is not read: after `timeout`, by its path, with
    its output in a file, inside a `$(`. So every shell command is read for
    the names it holds, whether or not its runs are read (`names`). A name
    is a word of letters, digits and `_+-`, alone or as the last part of a
    path, in any place of the command's text. A word of one dash and
    letters also names what follows its first `m` (`MODULE_OPTION`):
    `python -mmypy` names `mypy`. A program is not counted when a command
    names it before its first noted run, or names it more often than it runs
    it in the command of that run: a run in a folder outside the checkout
    only names its program. The state holds a hash of each such name, 512 at
    most, and once it holds 512 no program the session has not run yet is
    counted. A run the session starts another way, such as through a script,
    is not seen.
  - **A session that stores nothing.** A session is counted only while its
    state holds what its start wrote. `loom-session-start` writes it for a
    new session (`source` is `startup` or `clear`) whose shell commands are
    counted, and removes what an earlier part of the session left
    (`startFlags`). A session that is resumed gets no state: it knows what
    its earlier part learned. Nor does one that starts with no credential,
    which the hook reads before it signs the session up: its shell commands
    are not noted, so its first run after a credential comes is no first
    run. Nor does one whose start the hooks did not see. A start after a
    compaction changes nothing. Runs and names are noted from the prompt
    that read the repository's row on. A session that ran a shell command
    before that prompt loses its state and stores nothing: its first run of
    a program is unknown. So does one that ran a shell command of more than
    64 KiB, and one that reads a row after it noted a run or a name: the
    row is a second checkout's, or the session's copy of its own was
    removed. The day-old sweep of state files, at any session's start,
    removes the state and the row's copy a day after their last write, and
    the copy is written once: a session that lost either stores nothing.
    With no credential no hand-off runs at SessionEnd, and the launcher
    removes the state (`endFlags`).
  - **The state's lines.** The state is a file of lines. The session's start
    writes the first. Each shell command that changes the state adds one
    line after the others and rewrites none (`noteRuns`). So two shell
    commands whose hooks run at the same time are both noted, in the order
    their lines were written. Runs can be lost there: a run that its own
    call closed is left out of its line where the hook read a state with no
    run of that program, and stays out when the other command's line starts
    the program. `mytool --pretty x; ls mytool` closes its run, for one: it
    names the program once more than it runs it. The session then counts
    fewer runs of that program than it made, so it can miss a convention, or
    count one that all of its runs would not have shown. A command that
    changes nothing adds no line. The state is read as the first line with
    every later one folded in (`stateOf`). A last line with no line end is
    being written, and is not read. A file whose first line is not the
    start's is no state: a hook that read the state before another removed
    it adds its line to a new file.
  - **The row.** At SessionEnd `loom-session-memory` hands one
    `memory.set` to the flusher with the turns' hand-off, whether or not
    the turns are sent (`flagsPost`). The key is
    `repo:<id>/command-flags/shell`, one row a repository in the session's
    namespace, tagged `repo:<id>`, `source:<client>` and `command-flags`,
    with `files: []`, `source_class: "external"` and its programs as its
    entities (never a flag: the row names some by a hash). The value is one
    sentence:
    `In the repository tagged repo:<id>, flags that sessions added to a
command they had already run: <program> <flag> in <C> of <R> sessions that
ran <program>, on the first run in <F>.` Its pairs are joined by `; `. A
    pair enters the row with the first session that converged on it, and
    its counts start there: a session before it that ran the program is not
    counted. For a pair the row holds, a session that ran the program
    counts one more session that ran it, and one more that converged or had
    the flag on its first run (`revised`). The row names a flag by its word
    only for a pair it hands (`handed`). Any other pair holds
    `flag:<hash>`, a hash of the program's name and the word, which a session
    matches against its own flags. So recall of the row, and the primer's
    list of the newest memories, tell no session a flag that the line would
    not. A session that was handed a pair's line adds nothing to that
    pair's counts: it starts with the flag because it was told to. The
    counts of a pair therefore stay as they are while the row hands it, and
    a convention that no longer holds leaves the row only by
    `memory.delete` on its key. A pair that a third pair overtakes is
    handed no more: the row names it by its hash again, and it counts
    sessions again. A pair counts sessions until 30 have run its program:
    one the row does not hand by then stays as it is, so no later session
    writes the row for it, and it does not enter the row again while the row
    holds it. The row holds eight pairs: a new pair takes the place of a
    pair that one session converged on, or that counts no more and is not
    handed, the one whose program the most sessions ran, and is not stored
    where the row has no such pair. A pair that lost its place enters again
    as any other does. The write revises the row the session read
    (`if_match_sha256`), under the agent that wrote it, and is create-only
    (`absent`) after a miss. A row that another session wrote after this one
    read it refuses the write, and the session's counts are dropped: a
    session reads the row at its first bug report, so a long session loses
    its counts more often than a short one. A value that is not that
    sentence is left as it is, and so is one with counts that no sessions
    give, such as more than 30 that ran a program. A pair of the row whose
    program or flag is not counted is read as not there (`parseClaim`): a
    row written before a word joined a list prints no line for it, and the
    next write of the row leaves it out.
  - **What leaves the machine.** The program's name, three counts and the
    flag's word for a pair the row hands, or a hash of the program's name
    and that word for any other pair (`hidden`), under the repository's id.
    The hash has no secret part: who can read the row can try the program's
    flags against it and find the word. A value the secret redaction would
    change is not sent.
  - **What it does not do.** The line names no time: what a command takes
    is the command cost line's (**loom-record, command cost**, below). A command behind a `&&` or a `||` is noted as
    a run whether or not the shell ran it: the reader has the call's text,
    and no command's result. A `cd` that starts a call and fails before a
    `;` or a line end is followed all the same: the runs after it are noted
    in the folder it named. A change of folder or a program that the call's
    text does not spell as its own word (an alias, a shell function, an
    `eval`, a variable that expands to one) is not seen, and a run after
    such a change is noted in the command's folder. A session none of whose
    prompts read the row stores nothing. It is Claude Code only: the
    launcher that reads the shell commands is Claude Code's, and a Codex
    session reads no row and notes no run. It does nothing on Windows, where
    a `cd` can name a folder by a path the reader does not resolve
    (`/tmp/...`, a folder under the shell's own root). The row is an
    ordinary memory row, so recall can serve its sentence and the server's
    conflict check reads it, as with the test cost row.
  - **Switches and state.** LOOM_TEST_REPORT=off stops the note and the
    lines, and so does LOOM_PROMPT_CONTEXT=off; LOOM_SESSION_MEMORY=off
    stops the note and the write, and a session in code-only mode notes,
    stores and prints nothing. LOOM_PROMPT_PACK=off stops none of them. A
    session with no credential notes nothing and reads no row. At SessionEnd
    `loom-session-memory` removes the runs and the row from the session's
    state, whatever it stores, and the launcher removes them for a session
    that ends with no credential (`endFlags`). In a session that stays open
    they go with the other state files, a day after their last write.
- **loom-record, command cost.** A build, a type check or a test run can
  take minutes, and nothing in the repository says so. A session that does
  not know starts the command with the default timeout of a shell call,
  has it ended or moved to the background there, and spends model requests
  waiting for it. The launcher notes what a shell command took from the
  payload of every Bash PostToolUse and PostToolUseFailure, with no model
  call (`noteCall` in lib/command-cost.mjs), where the session's shell
  commands are counted (`countsRuns`, as for the command conventions) and
  from the prompt that read the repository's row on. The feature page has
  the rules in full
  ([command cost](../../../docs/features/integrations/claude-code.md#command-cost)).
  - **The clock.** The host's: the payload's `duration_ms`, the time the
    call ran, which leaves out a permission prompt. A call reached its
    timeout where its response holds `timedOutAfterMs` (the host moved it
    to the background) or its failure's text holds a line that starts
    `Command timed out after`. A payload with no `duration_ms` and no
    `timedOutAfterMs`, a call in the background, one the person stopped (`is_interrupt`, or
    `interrupted` in the response) or moved to the background (a
    `backgroundTaskId` with no `timedOutAfterMs`), and one that took under
    60 s and reached no timeout that long are not noted.
  - **The call's programs.** The time is the call's, and a call often
    holds more than one command: an edit, a type check and a test run, or
    a build and an echo of its status. A call is read as the command
    conventions read one (`commandsOf` in lib/command-flags.mjs), each of
    its simple commands by the first stage of its pipeline, and each
    command is one of three (`lead`). A quick one adds nothing: a shell
    builtin (`echo`, `export`, `source`, `test`), a program that reads or
    moves files, a git command that works on the checkout alone (`status`,
    `diff`, `log`, `show`, `add`, `stash`, `checkout`, `restore`, `branch`,
    `rev-parse`, `apply`, `reset`), and `python` given its script inline
    (`-c`, `-`, a here-document). A builtin or a program is quick by its
    bare name (`./test` is of unknown cost), and `python` given an inline
    script by any path. A command that only assigns variables adds nothing. A
    timed one is named: a bare program
    name the command conventions count, or a build tool or a package
    runner they leave out (`RUNNERS`), with at most two bare words that
    follow it at once (lower-case letters, digits and `:_-`):
    `cargo test`, `npm run build`, `make check`. `python -m <module>` stands as
    the program, for a module with no dot that is itself timed (not
    `python -m pip`), and a program written as a plain path is named by
    the path's last part (`./gradlew test` is `gradlew test`); a first
    word with a `/` that is no plain path (a redirect's target, a value
    added to a variable) is of unknown cost. Flags, paths and every
    later word are left out. A name that would say nothing of what ran is
    no name. There are three, each with a word after it: a runner that
    is the call's program or that a word before it starts
    (`make -j8 check`, `make V=1 check`, `uv run make -j8 check`), where a
    redirect after it leaves the runner; the `run` of a tool whose `run`
    takes a program or a file (`RUN_TAKES`: `uv run --extra dev pytest`,
    `go run ./cmd/server`) and the `exec` of `npm`, `pnpm`, `yarn` or `bun`
    by any of its spellings, `npm x`, `bun x`, `pnpm dlx` and `yarn dlx`
    (`EXEC_WORDS`: `npm exec -- tsc`,
    `pnpm dlx --package typescript tsc`); and a shell, an interpreter or a
    word of `OTHER_COMMAND` that the word before it starts (`starts`:
    `uv run python scripts/build.py`, `npx tsx build.ts`,
    `pnpm exec node build.js`). `npx`, `bunx`, `uvx` and `pnpx` start a
    program only as the call's program or after a word that starts one
    (`make npx` is a target). Any other word after a program is its
    own (`make eval`, `npm run profile`, `tox run`, `vitest run`,
    `mypy python`). Not known: a wrapper outside these lists
    (`corepack npx tsx build.ts` is `corepack npx tsx`), `uv tool run`, and
    `cargo make` before a flag (`cargo make --no-workspace build` is
    `cargo make`). The quick
    programs are a closed list (`QUICK`, `READ_PROGRAMS`): any other
    program is timed, and the words after it, quoted or not, are read as
    its bare words. Any other command is of unknown cost: a
    wrapper (`timeout`, `env`, `sudo`), a shell or an interpreter given a
    script file, a program that acts outside the checkout (`docker`,
    `ssh`, `git fetch`), `sleep` and `wait`. The call is named by its
    distinct timed programs, sorted (`leadsOf`), and is not noted where it
    is not read, holds a command of unknown cost, puts a part in the
    background with `&` (a `&>` or `|&` redirect reads as one), names no
    timed program or more than three, or ran for over an hour. Every
    command of the call's text names it, whether or not the shell ran it
    (`make build || make clean` is a call of both). A call
    whose one timed program is a pytest run of one test file, in a session
    that has the test report, is the test cost row's, and is not noted. The call ran in the
    checkout of the row the session read: the payload's folder and the
    folder the call's `cd` leads to from it are both the checkout's own.
  - **The state.** One line a noted call in the session's private state
    (`loom-command-cost-<session>.jsonl`): the names of its timed
    programs, the seconds and whether the call reached its timeout. A call adds a line
    and rewrites none.
  - **The row.** At SessionEnd `loom-session-memory` hands one
    `memory.set` to the flusher (`commandsPost`): the session's calls are
    those of the checkout of the row it read, wherever it ends. The key is
    `repo:<id>/command-cost/shell`, tagged `repo:<id>`, `source:<client>`
    and `command-cost`, with `files: []`, `source_class: "external"` and
    its programs as its entities (the module for `python -m <module>`). The value is one sentence:

    ```text
    In the repository tagged repo:<id>, shell calls that take a minute or more: a call that ran `cargo test` can take about 310 s; a call that ran `npm run build` and `npm test` ran past a timeout of 120 s.
    ```

    It holds two entries at most, each a set of programs whose call took
    60 s or more, with the longest time such a call took, whether it
    failed or not. A longer call raises the measure where it is more than
    a quarter and two seconds over it, and a shorter one lowers nothing: a
    warm build and cached test results end sooner. A timeout a call
    reached takes the measure's place where it is longer, and a set whose
    calls only reached their timeout is held with that timeout. A new set
    takes a free place, else the place of the row's cheapest entry where
    it costs over a quarter more (`revised`). The write revises the row
    the session read (`if_match_sha256`) and is create-only (`absent`)
    after a miss; a row another session wrote since refuses it. A value
    that is not that sentence is left as it is and prints no line
    (`parseClaim`); an entry of it with a name `lead` would not give, as
    of a program this version does not time, is left out, and the next
    write drops it. A cost over an hour is no claim's. That bounds what a
    writer of the namespace can make the line say: two entries of three
    names each (a program name, for python `-m` and a module name, and two
    short lower-case words, 120 characters in all), and a cost of an hour
    at most.

  - **What leaves the machine.** The names of each call's timed programs
    and seconds, under the repository's id, and the row only where the
    secret redaction leaves its text as it is. No flag but python's `-m`
    is sent, and no word with a `/`; a `.` only in an interpreter's version
    (`python3.11`). A bare word after a program is part of its name, a
    folder of one lower-case word too (`pytest tests`).
  - **What it does not do.** It does not say which of a call's programs
    took the time: a call that ran a type check and a test run is told as
    that pair, and the time of a quick command, an inline script, a
    script that `source` runs, what `find -exec` starts and a later stage
    of a pipeline is charged to the call's programs. A call with a flag
    between the `run` of `uv`, `poetry`, `pdm`, `hatch` or `pipenv` and
    what it starts is not noted (`uv run --frozen pytest`), nor is one
    whose script after that `run` is spelled like a wrapper
    (`pdm run watch --port 3000`) or one that sends a `run`'s output to a
    file (`cargo run > out.log`). A wrapper script of a build tool is no
    runner (`./gradlew --info test` is `gradlew`), and an interpreter that
    `pnpm`, `yarn` or `bun` starts with no `exec`, `x` or `dlx` stays in the name
    (`pnpm tsx build.ts` is `pnpm tsx`). It notes no call with a substitution,
    a loop, a shell keyword as a word (`echo done`), a wrapper, a script
    file or a later `cd`, and reads no later stage of a pipeline. The same
    programs in two folders, or with different flags or paths, are one
    entry, which holds the longest. Nothing lowers an entry, so a measure
    taken on a slow machine stays. A command that never ends, such as a
    development server, is held as one that ran past its timeout and can
    take one of the row's two places. A failed call whose own output
    starts a line with `Command timed out after` reads as one that reached
    its timeout. A bare word after the program is
    taken as a subcommand: one that is a secret the redaction does not
    know would be sent in the name. A session none of whose prompts read
    the row stores nothing. It is Claude Code only, on a POSIX host.
  - **Switches and state.** Those of the command conventions:
    LOOM_TEST_REPORT=off and LOOM_PROMPT_CONTEXT=off stop the note and the
    line, LOOM_SESSION_MEMORY=off the note and the write, and code-only
    mode all three. The calls and the row leave the session's state at
    SessionEnd, whatever is stored (`endCommands`), and with the other
    state files a day after their last write.
- **loom-usage.** Reads the transcript's last MiB, dedupes assistant turns
  by message id (sidechains skipped) and posts their raw usage counters to
  cost.record_turns; the server prices them. Not wired for Codex, whose
  transcript carries no per-turn usage.
- **loom-working-memory.** The session's "where was I" note: one
  working_memory.set per project (block session:<project>) with the goal,
  `git status --short --branch`, the files edited this session, the last
  check (`last check: <command> — <summary>`: the last shell command whose
  output holds a test runner's or checker's summary line in its last 4,000
  characters, passed or failed, every such line when a command ran several
  checks, unittest's `Ran N tests` line with the `OK` or `FAILED (...)`
  under it; the command whole when it is 220 characters or less, else from
  its first part (a line, or what follows `;`, `&&` or `||`) that names a
  test runner or starts mypy or ruff (bare, by a path, or through `uv run`,
  `poetry run` or `python -m`), with the `cd`, `export` and `source` parts
  right before it, so an edit that leads a long command is left out, cut at
  220 characters, the summary at 160, then, when the summary reports a
  failure or an error, the last three lines at most of the output's last
  4,000 characters that name what failed (pytest's `FAILED` and `ERROR` lines, unittest's `FAIL:` and
  `ERROR:` headers, mypy's `path:line: error:` lines, else pytest's `E`
  lines), each cut at 120 and added while the command, the summary and
  these lines together stay within 386 characters, with
  `(files were edited after it)` when an edit tool call of the main thread
  follows it; the run and the edits are read from the transcript's last MiB
  alone, which reaches the session's end unbroken) and the last
  assistant text (500 characters: the whole text, or its start and its
  end), written only when it changed (always at PreCompact). The branch
  line stays under the goal, and the check and the reply come before the
  uncommitted paths and the files: the session-start primer shows about
  the first 2,000 characters of the block and reads the branch from it,
  and the tree can be read again. A note over 3,000 characters sheds
  uncommitted paths, then file names, and keeps the check and the reply.
  At SessionEnd it is written only for a session that ended
  inside a turn just then, read from the transcript's last MiB before any
  git call. The row that decides is the last prompt, tool result or reply
  row of the main thread. Passed over are rows of other types, sidechain
  rows, user rows the client injected (`isMeta`), a compaction's summary, a
  user row with nothing past the client blocks that open a prompt (a local
  command's output, a shell line typed at the prompt) or whose text after
  them opens with `<` (a local command's echo, with or without arguments; a
  prompt that begins with markup is passed over with it), and the client's
  report of a failed request (`isApiErrorMessage`), after which no Stop
  runs. A prompt typed after an IDE's open-file or selection block counts:
  the block is left out, as conversation capture, session memory, the
  session brief and the test gate leave it out of the prompt they read.
  The turn is open when that row is a tool call, the text before one, a
  tool result, a prompt, or a reply with no text; it is finished when the
  row's message stopped with `end_turn`, or the row has text and
  no tool call and its message did not stop for one. The row must also be
  recent: its `timestamp` within 15 minutes before the hook runs
  (`OPEN_TURN_WINDOW_MS` in `lib/working-memory.mjs`; a row with no
  timestamp that parses is not recent). A turn limit, a signal or a failed
  request ends a session within that time of its last row, unless one call
  ran longer (a subagent, a command under a raised limit), and then no note
  is written; a session left on an interrupted turn and closed later is
  past it. So a session whose
  last turn finished writes nothing at SessionEnd, whatever has changed
  since its Stop, and closing or resuming an older session long after its
  last row leaves a newer session's note in place. A session closed inside
  a turn within those 15 minutes writes the project's note, whichever
  session wrote it last. Nothing is written for a client whose
  transcript is missing or in another shape, which is why the Codex wiring
  does not start the script at SessionEnd. The
  primer after a compaction or a resume loads it first, and so does a new
  session's unless its checkout is on another branch than the note names. With
  `LOOM_PLUGIN_SCRATCHPAD=on`
  each Stop also appends the turn's one-line conclusion to the run's
  scratchpad block. No note is written for a session that ever went off the
  record. An `off-record` line no span accounts for, in the transcript rows it
  reads (the first 256 KiB and the last MiB) or the turn journal's last 400
  rows, is kept as a span first, so the session stays noteless once later
  turns push the line out of what the hook reads; where the span cannot be
  written, no note is written either.
- **loom-conversation.** See the guarantees above. It reads at most 8 MB and
  sends at most 50 turns per Stop from its byte cursor; the rest follows at
  the next Stop. In a checkout with a remote each append carries
  `metadata: {"repo": "<id>"}`, the id of the session's `repo:<id>` tag. With the owner's Record conversations switch cached off it
  sends nothing and moves the cursor past the window. Without a parseable
  transcript it posts the turn journal's rows plus `last_assistant_message`.
- **loom-session-brief.** Reads the transcript from its byte cursor (the
  window's first 2 MB and last 6 MB when larger), turns it into typed events
  (asks, replies, edits, commands, errors, reads, todos, checks with the
  output lines that name what failed, printed PR and commit identifiers) and
  posts them to session.brief_save through the flusher; the
  server revises auto/<project>/<branch>. The save names the session's run
  (`run_id`, none with `LOOM_RUN_LEDGER=off`), whose change summary takes
  the done items and dead ends it adds to the brief. The cursor moves before the post
  and the flusher restores it if the save fails. A first save needs a user
  ask plus an edit or a dozen events. Recording off skips the window, and so
  does a window that touches an off-the-record span; its switch lines are
  never sent, and an `off-record` line in it that no span accounts for is
  kept as one first, or, where that cannot be written, holds the cursor.
- **loom-session-memory.** Hands the session's user prompts and assistant
  text (the last 8 MB of the transcript, else the turn journal) to
  memory.set_from_messages(defer=true) in windows, through the flusher; the
  server extracts the facts and the summary. A window is the turns after the
  session's cursor (a byte offset into the transcript, or a row of the turn
  journal for a client whose transcript is in a shape of its own), with up to
  20 turns before it as `last_messages`, which the extractor reads and does
  not extract again. One goes before every compaction; at a Stop once
  `LOOM_SESSION_MEMORY_EVERY_TURNS` (40) user and assistant turns follow the
  cursor, or once two do and the last hand-off (the cursor's last write, or
  the session's first turn before there is one) is
  `LOOM_SESSION_MEMORY_IDLE_MINUTES` (30) old, 0 turning that rule off; and
  at SessionEnd, which sends the rest and removes the cursor and the recalled
  stash. A session that is never ended, or whose host is killed, has had its
  turns extracted up to its last window. The cursor moves before the post
  goes to the flusher, which restores it when the post fails; a hook that
  reads the cursor after another moved it sends nothing for those turns. No
  lock is taken: a flusher killed after a failed post and before its restore
  loses that window, and two hooks of one session that overlap between the
  read and the move send one window twice, which the write path's duplicate
  handling absorbs. The server keeps the facts of a session's earlier windows
  ahead of a later one's in the session summary; one that predates windows
  writes each window's own, so the summary there holds the last window's
  facts. A hook's feedback, which the client
  writes into the transcript as a user row, is not a turn: the user did not
  say it. The body of a slash command or a skill the user invoked is a turn.
  A window with fewer than two turns, no
  user prompt or under 40 bytes of user and assistant text is not sent and
  the cursor stays, so its turns join the next window. The
  body sent at SessionEnd also names the files the session changed in its
  checkout, which are not known before the session ends, so a session whose
  last turns went in an earlier window names none
  (`changed_files`: the path, the time each was last written and the names of
  the definitions its changed lines are in, never its content), from which the
  server decides the session's fix record whatever
  tool wrote them: what `git diff --name-only` lists against the newest
  commit made before the session began and the untracked files git does not
  ignore, without the ones last written before the session. A file that a
  pull, a merge, a rebase or a branch switch rewrote during the session is
  among them. The definitions are read from `git diff -U0` against that
  commit, with the flags every hook's diff passes (`DIFF_ARGS`: the user's
  diff settings change neither the paths nor the hunks, and no textconv or
  external program runs), in a file whose extension is a programming
  language's (a document, configuration and a file without an extension name
  none): the definition
  git prints in each hunk header, and each added line that opens a definition
  (`class`, `def`, `function`, `func`, `fn` and the like), at most four names
  of a file. Git prints the nearest line above the
  change that starts in the first column, so a change inside a method is
  named by its class and a change to module-level code below a function by
  that function; a file left dirty before the session that the session wrote
  again names the definitions of both changes. A server whose extractor leaves
  no fix record for the session, or that makes no model call for a session
  capture (`LOOM_MEMORY_EXTRACT_SESSION_CAPTURES=false`), states the fix
  record from them; a file with none (an untracked file, a
  language whose definitions git or that pattern does not name) is listed
  without. That is at most five git calls of at most a second each, made by
  the hook before it hands the request to the flusher. The
  capture carries the tag `change:<HEAD>`, the commit that holds what the
  session changed, which a later session's recall compares with its own
  checkout (**loom-prompt-recall**), only when the checkout shows that `HEAD`
  holds it: that list holds a file, nothing in the checkout is modified or
  untracked (`git status --porcelain --untracked-files=normal`, so a
  `status.showUntrackedFiles` setting hides none), and `HEAD`'s history has
  a commit made since the session began that touches every file the
  session's edit tool wrote (`git log --since`). A clean checkout on a new
  commit does not show it: a session that commits its change on one branch
  and then checks out a newer one ends on a commit without that change, and
  names none. Nor does a session name one whose transcript shows no
  edit-tool call (a change made by a command, or by Codex's patch tool,
  which the hook does not read), or whose change is spread over commits of
  which none touches every file. Three more git calls of at most a second
  each, run beside the event's other scripts and not ahead of them. The
  list is left out, and the server reads the session's edit-tool calls
  instead, when the transcript is longer than the 8 MB the hook reads (its
  tail shows neither when the session began nor every edit-tool call), the
  session's folder is no checkout, no commit is older than
  the session, a git call fails, a changed file is deleted, more than 50
  files changed, another repository's folder inside the checkout (a
  submodule, a nested clone, a linked worktree) was written during the
  session, or an edit tool wrote a file the list would leave out: one outside
  the checkout, one git ignores, one of another repository inside it. The
  edit-tool calls are read from a Claude Code transcript; a Codex session's
  list is sent without that check. A server before 1.4.0 ignores the field.
  Once a session start showed the person that Loom counts user corrections in
  the namespace, and while they are counted (**loom-session-start, user
  corrections**), each window declares `count_user_corrections: true` and sends
  the keys of the recalled-key stash as `served_keys` (at most 200, first
  recalled first), so the server can record the turns where the person corrects
  the agent and name the memory a correction contradicts. A server that does
  not know the fields names them in `ignored_args`. The
  hook removes the session's recalled-key stash after the last window is
  handed off, whatever it sent
  (loom-capture removes its code-trace stash). The turn journal stays, because
  the other SessionEnd hooks run alongside it and read it too;
  loom-session-start removes this user's tmp state files untouched for 24
  hours. Every tmp state file the hooks keep is mode 0600, and none is read or
  written through a symlink or from a file another user owns.

## SessionEnd budget

Claude Code gives all SessionEnd hooks a shared 1.5 s budget and ends the
ones still running when it is spent. Loom registers one, `loom-record`,
which writes the payload to a job file, starts one detached process on it
and exits: the host waits for node to start, one file write and one spawn.
The detached process runs the event's six recording scripts. It has its
own session and no inherited stdio, so neither the hook's exit nor the
client's ends it, and the client has nothing to cancel: `run.complete`, the
`observe.crystallize` that starts the server's extraction, and the flushers
that carry the last turns, session memory and the brief finish after the
client has exited, each request inside the hooks' own bound; a flusher
starts a batch's turns for up to four bounds, one at a time. Run in the
hook, they would be cancelled, and the session's close lost, whenever the
server took longer than the budget to answer.

What a detached process cannot outlive is its machine. A host torn down the
moment the client exits (a container whose entrypoint is the client, a CI
runner that kills what a job leaves behind) loses what the process had not
sent by then. Such a host sets `LOOM_SESSION_END_WAIT=true`: `loom-record`
then runs the six scripts in the hook and exits when they have returned,
about half a second, most of it the conversation script's settle; a
session that ended inside a turn adds the note's `git status`, bounded at
1.5 s. By then
`run.complete` is answered, `observe.crystallize` is sent, and the flushers
that carry session memory and the brief have run beside it for most of that
time; the last turns are handed to a flusher just before, and a host torn
down in that instant can lose them, unless it waits until `$TMPDIR` holds
no `loom-flush-*.json` file. The hook then has the client's budget, which
`CLAUDE_CODE_SESSIONEND_HOOKS_TIMEOUT_MS` raises for a slow server. A process
that died leaves its job file, which the client status check counts and
`node loom-record.mjs SessionEnd - <job file>` replays. Codex gives the
event one second and starts each script itself, so `loom-run.mjs` awaits
its `run.complete` and exits at once.

## Local-first mode (off by default)

`LOOM_CODE_LOCAL_FIRST=on` (or the plugin option `local_first`) is the one switch for people who want their working tree searched, not the index: the code guard stands down entirely, whatever the commits (every grep and Read runs locally), and the session primer says so and skips the repo map; `git config loom.codeShunt local_first` (or `off`) does the same for the guard in one repository. Everyone else keeps the default: the index answers only files unchanged since the indexed commit, and nothing in a checkout with no base commit both it and the server hold; there is no commit-distance or fetch-overdue stand-down, and every other file is read or grepped locally.

## Settings

Install-time options (`claude plugin install clickhouse-loom@loom --config key=value`)
reach the hooks as `CLAUDE_PLUGIN_OPTION_<KEY>`: `server_url`, `token`,
`local_first`, `prompt_pack`, `prompt_recall`, `prompt_context` ([what a prompt
gets](#what-a-prompt-gets)), `stop_test_gate` (**loom-test-gate**, above),
`test_report` (**loom-test-report**, above), `native_memory`
(**loom-session-start, native memory**, above), `record_sessions`,
`capture_review`, `user_corrections`, `run_presence` (**loom-run, live
state**) and `code_repo` (`CLAUDE_PLUGIN_OPTION_CODE_REPO`). Choose the listing and mode in the complete
`server_url` query, for example `?toolset=coding+tracker&schema_profile=plugin`.

Claude Code's hooks and header helper derive their control-plane base from the
installed MCP endpoint: `CLAUDE_PLUGIN_OPTION_SERVER_URL`, then
`CLAUDE_CODE_MCP_SERVER_URL`, else `/mcp?toolset=coding&schema_profile=plugin`
appended to `LOOM_BASE_URL` or `http://localhost:7777`. An explicit endpoint
wins over the default base; `config.json.url` does not select this destination.
The base keeps any proxy prefix before `/mcp` and excludes the endpoint's query.

Generic clients and Codex use the base-URL lookup: `LOOM_BASE_URL`, then
`CLAUDE_PLUGIN_OPTION_SERVER_URL` (a complete MCP endpoint there gives its
base), then `url` in ~/.loom/config.json (`LOOM_CONFIG_FILE`), then `server_url`
in the plugin's `plugin-defaults.json`, then `http://localhost:7777`. Codex's
MCP entry is fixed separately; changing a hook's URL does not replace that
entry.

Credentials resolve from `LOOM_API_KEY`, then the `token` install option (hooks
only), then the file `LOOM_API_KEY_FILE` names, then `token` in
`~/.loom/config.json`, then `~/.loom/token` with `LOOM_API_KEY_FILE` unset.
Claude Code gives a plugin's header helper neither the options nor those
environment variables, so it reads `~/.loom/config.json` and `~/.loom/token`.
A hook's process reads `~/.loom/config.json` once; the OpenCode plugin, which
runs in OpenCode's process for as long as OpenCode runs, reads it at every
call, so a token, URL or scope saved meanwhile serves the next call.
Workload-agent credentials follow the rule below.

An agent with no Loom token of its own sets `LOOM_CLIENT_ID` (a workload trust,
`loom bot create --agent-claim`) and `LOOM_WORKLOAD_TOKEN` or
`LOOM_WORKLOAD_TOKEN_FILE` (the OIDC token its control plane issued it). Right
after `LOOM_API_KEY`, the hooks and the MCP headers helper then use the token
`bin/loom-agent-token.mjs` exchanges it for (RFC 8693), which never outlives the
workload token: saved 0600 in ~/.loom/agent-token-<hash of LOOM_CLIENT_ID>.json,
bound to the workload token it was exchanged for, renewed halfway through its
life, and not retried for 30 s after a failed renewal. The OpenCode plugin
exchanges it in OpenCode's process, one exchange at a time, since a child would
start OpenCode's binary, and no call waits for it: a call uses the token saved
when it starts, so an agent's first call, with none saved yet, runs unjudged.
Agents of one client that share a home overwrite each other's file and exchange
on every call; give each its own `HOME`. Use the file
form for a workload token that lives minutes and is rotated: one in
`LOOM_WORKLOAD_TOKEN` serves only until it expires. When the exchange fails the
agent has no credential: never `~/.loom/config.json`, never `~/.loom/token`, never
a sign-up, and the scope a person saved there is not used either; SessionStart
says so once.

Switches read on/true/1/yes and off/false/0/no. Defaults in parentheses.

| Setting                                                                                                                                       | Read by                                                             | Meaning                                                                                                                                              |
| --------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_API_KEY`, `LOOM_BASE_URL`                                                                                                               | every hook                                                          | the credential and the server                                                                                                                        |
| `LOOM_ORG`, `LOOM_NAMESPACE`, `LOOM_AGENT`                                                                                                    | every hook                                                          | identity; default from the token's claims (`coding` namespace)                                                                                       |
| `LOOM_PROJECT_NAME`, `LOOM_PROJECT_SCOPE` (tag)                                                                                               | every hook                                                          | project name override (file memory is asked by repository); `namespace` makes it the namespace                                                       |
| `LOOM_REPO_REMOTE`                                                                                                                            | every hook                                                          | the remote the `repo:<id>` tag hashes; file memory is then asked by that id alone                                                                    |
| `LOOM_MODE` (both)                                                                                                                            | every hook, headers helper                                          | Hook mode for Codex and hand-wired clients. The Claude Code plugin uses its `server_url` query.                                                      |
| `LOOM_CLIENT` (claude-code)                                                                                                                   | every hook                                                          | the client name when no argument names it                                                                                                            |
| `LOOM_HOOK_TIMEOUT_MS`, `LOOM_HOOK_EXIT_MS`                                                                                                   | every hook                                                          | request bound and exit grace overrides                                                                                                               |
| `LOOM_HOOK_DEBUG` (off)                                                                                                                       | hooks ending in `runHookMain`                                       | swallowed errors to stderr, redacted                                                                                                                 |
| `LOOM_AUTO_SIGNUP` (on)                                                                                                                       | session-start, headers helper                                       | first-session sign-up                                                                                                                                |
| `LOOM_INJECT_CONTEXT` (on)                                                                                                                    | session-start                                                       | the primer                                                                                                                                           |
| `LOOM_CONTEXT_TOKEN_BUDGET` (1200), `LOOM_CONTEXT_RUNS` (off), `LOOM_CONTEXT_RUNS_LIMIT` (8)                                                  | session-start                                                       | primer budget, kept within the 200 to 12,000 `context.pack` takes, and the runs shortlist                                                            |
| `LOOM_CODE_MAP` (on), `LOOM_CODE_MAP_TOKEN_BUDGET` (0 = no map)                                                                               | session-start                                                       | the repo map                                                                                                                                         |
| `LOOM_CODE_PRIMER_BUNDLE` (0 = off; the Codex plugin's `code_primer_bundle`)                                                                  | session-start                                                       | the primer bundle's token budget, 500–2,500: the indexed files, less those the checkout changed, kept while the primer is within 10,000 characters   |
| `LOOM_TASK_INBOX_LINE` (on)                                                                                                                   | session-start                                                       | the task inbox line                                                                                                                                  |
| `LOOM_COLLECTIONS_LINE` (on)                                                                                                                  | session-start                                                       | the collections line                                                                                                                                 |
| `LOOM_SETUP_LINE` (on)                                                                                                                        | session-start                                                       | the setup line                                                                                                                                       |
| `LOOM_NATIVE_MEMORY` (unset), the `native_memory` option / config key                                                                         | session-start, loom-client-status                                   | both: no session-start line about native memory, and its notice only once it is newly turned on or written while off; loom-status says so on its row |
| `LOOM_SESSION_BRIEF` (on), `LOOM_SESSION_BRIEF_PRIMER` (off), `LOOM_SESSION_BRIEF_KEY`, `LOOM_SESSION_BRIEF_TIMEOUT_MS` (90000)               | session-brief, session-start                                        | briefs, the primer line, a fixed key, the flusher's bound                                                                                            |
| `LOOM_PROMPT_CONTEXT` (on)                                                                                                                    | prompt-pack, prompt-rows, prompt-recall, loom-record, session-start | off: the plugin adds nothing to a prompt and notes no command conventions and no command cost                                                        |
| `LOOM_PROMPT_RECALL` (first)                                                                                                                  | prompt-recall                                                       | first, on or off; a value that names none is off; off leaves the memory search to the primer                                                         |
| `LOOM_PROMPT_RECALL_MIN_CONF` (0.5), `LOOM_PROMPT_RECALL_TOP_K` (3), `LOOM_PROMPT_RECALL_BUDGET` (600), `LOOM_PROMPT_RECALL_MAX_CHARS` (1600) | prompt-recall                                                       | the confidence bar, hits per plane, pack budget, injected cap                                                                                        |
| `LOOM_PROMPT_PACK` (auto), `LOOM_PROMPT_PACK_MIN_CONF` (unset: low-risk, or a pick worded `high` or `medium`), `LOOM_PROMPT_PACK_TOP_K` (3)   | prompt-pack, loom-record, session-start                             | per-prompt code pointers (`auto`, `on`, `off`); their confidence gate and count                                                                      |
| `LOOM_PROMPT_PACK_TIMEOUT_MS` (2500)                                                                                                          | prompt-pack                                                         | the bound for a prompt that asks for no pick: its repository lookup and its answer, together                                                         |
| `LOOM_PROMPT_PACK_PICK_TIMEOUT_MS` (6000)                                                                                                     | prompt-pack                                                         | a searched bug report's bound, in place of the one above: its search asks for the listwise pick                                                      |
| `LOOM_CHECK_COMMANDS` (unset)                                                                                                                 | capture, loom-record                                                | comma-separated command prefixes, each 1 to 80 characters, whose exit status is a check (**loom-run, checks**)                                       |
| `LOOM_RUN_LEDGER` (on), `LOOM_PLUGIN_RUN_RETAIN` (server default)                                                                             | run                                                                 | the run ledger; keep, demote or expire the run's rows                                                                                                |
| `LOOM_RUN_PRESENCE` (on; the plugin option `run_presence`)                                                                                    | run, session-start                                                  | off: the runs this machine starts show no presence outside their namespace (**loom-run, live state**)                                                |
| `LOOM_CAPTURE_ASKED_DECISIONS` (on; the plugin option `capture_asked_decisions`)                                                              | capture, session-start                                              | off: no answer given in a session is recorded as a decision, and no notice says it is (**loom-run, asked decisions**)                                |
| `LOOM_SESSION_END_WAIT` (off)                                                                                                                 | loom-record                                                         | on: the SessionEnd hook sends the session's close itself, for a host that ends with the client                                                       |
| `LOOM_OBSERVE_SKIP_TOOLS`, `LOOM_OBSERVE_DEDUPE_S` (60)                                                                                       | capture                                                             | tools never observed; read dedupe window                                                                                                             |
| `LOOM_CAPTURE_CONVERSATIONS` (on), `LOOM_CONV_SETTLE_MS` (350)                                                                                | conversation                                                        | capture; wait for the last reply to flush                                                                                                            |
| `LOOM_USAGE` (on)                                                                                                                             | usage                                                               | usage counters                                                                                                                                       |
| `LOOM_WORKING_MEMORY` (on), `LOOM_PLUGIN_SCRATCHPAD` (off)                                                                                    | working-memory                                                      | the note; the per-turn scratchpad                                                                                                                    |
| `LOOM_SESSION_MEMORY` (on), `LOOM_SESSION_MEMORY_EVERY_TURNS` (40), `LOOM_SESSION_MEMORY_IDLE_MINUTES` (30)                                   | session-memory, test-report, loom-record, session-start             | the session hand-off and when a Stop makes one (0 turns a rule off); the test cost note, the command conventions note and the command cost note      |
| `LOOM_MENTOR_HINTS` (on)                                                                                                                      | mentor-hint                                                         | mentor hints                                                                                                                                         |
| `LOOM_NAMESPACE_HEALTH` (on)                                                                                                                  | namespace-health                                                    | the session's namespace audit                                                                                                                        |
| `LOOM_MCP_CODE_SCOPE` (on)                                                                                                                    | headers helper, session-start                                       | the X-Loom-Code-Scope header                                                                                                                         |
| `LOOM_MCP_HOOK_WAIT_MS` (5000)                                                                                                                | headers helper                                                      | how long a helper with no token waits for the hook to save one                                                                                       |
| `LOOM_MCP_CONTEXT_WAIT_MS` (1500)                                                                                                             | headers helper                                                      | how long the helper waits for the checkout context SessionStart publishes                                                                            |
| `LOOM_SHUNT_REPORT` (on)                                                                                                                      | code hook, headers helper, session-start                            | off: the code hook records no event, the MCP connection names no session (`X-Loom-Conversation-Id`), and no recording notice is shown                |
| `LOOM_CODE_REPO` (unset), the `code_repo` option / config key                                                                                 | repo-scope, every code hook                                         | the fallback repository for the index: outside a checkout, or when the checkout has none                                                             |

The code-plane hooks' own settings (`LOOM_CODE_SHUNT`, `LOOM_SHUNT_*`,
`LOOM_FILE_CONTEXT*`, `LOOM_BLAST_*`, `LOOM_TEST_GATE*`, `LOOM_VALIDATE_GATE`,
`LOOM_TRACKER_SHUNT*`, `LOOM_CODE_LOCAL_FIRST`) are described with their
hooks above and in the plugin README.
