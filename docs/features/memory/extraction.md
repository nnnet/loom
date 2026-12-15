---
description: Extract durable facts from agent transcripts, keep links to their source turns, and apply the namespace’s write policies.
seo:
  title: Extract memories from agent conversations
---

# Extraction from transcripts

`memory.set_from_messages` takes a transcript and the server decides what in it is
durable. Use it when the caller cannot decide inline what to save: raw API consumers,
batch importers, and coding-agent hooks that capture a session as it goes. A caller that
already knows the fact should call `memory.set` ([writing](./writing.md)). Extraction
writes through `memory.bulk_set`, so every extracted fact meets the same blacklist, lock,
pin and conflict checks. Configure a real LLM provider for meaningful extraction. The
stock fake provider is a deterministic development/test client that can synthesize
facts.

## What a call does

```mermaid
flowchart LR
  A["messages + last_messages"] --> B["evidence rows<br/>(loom.memory_evidence)"]
  A --> C["loom.fetch_namespace_categories"]
  C --> D["loom.fetch_existing_memories"]
  D --> E["loom.llm_extract"]
  E --> F["drop steps<br/>(echoes, narration, non-durable)"]
  F --> G["loom.hash_dedup"]
  G --> H["loom.bulk_write<br/>(memory.bulk_set)"]
  H --> I["written[] with per-row verdicts"]
```

1. The turns are stored as evidence first (`loom.memory_evidence`), so a fact can be
   traced to its sentence (`memory.evidence`) and the raw wording stays searchable
   (`memory.recall`).
2. The default pipeline runs these steps in order:

   | Step                              | What it does                                                                                                                                                                                                                                                                         |
   | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
   | `loom.fetch_namespace_categories` | Loads the namespace's categories, so extracted tags use that taxonomy.                                                                                                                                                                                                               |
   | `loom.fetch_existing_memories`    | Shows the extractor the nearest existing memories, so it does not repeat them.                                                                                                                                                                                                       |
   | `loom.llm_extract`                | The extraction call; long transcripts are split into segments, one call each. Outside a session capture it reads the namespace's accepted entity types and verbs first ([entity types](../entity-graph.md#entity-types)).                                                            |
   | `loom.drop_recall_echoes`         | Drops a fact whose value names another memory key of the namespace.                                                                                                                                                                                                                  |
   | `loom.drop_session_echoes`        | Drops facts that restate what the session's own Loom calls wrote, asked or got (`session_values`).                                                                                                                                                                                   |
   | `loom.drop_activity_narration`    | Drops narration of tool activity with no outcome ("User read lines 1-1000 of X").                                                                                                                                                                                                    |
   | `loom.drop_non_durable`           | Coding captures only: drops status snapshots, housekeeping, first-person plans, in-batch repeats.                                                                                                                                                                                    |
   | `loom.verify_durable`             | Coding captures only: a model pass drops a fact that is non-durable, that another fact of the capture restates or replaces, or that a stored memory already states, and routes a user's decision of a stored idea to [adoption](#a-users-decision-adopts-a-stored-idea). Fails open. |
   | `loom.hash_dedup`                 | Drops facts whose canonical content hash is already stored.                                                                                                                                                                                                                          |
   | `loom.bulk_write`                 | Adopts the stored ideas the verifier routed to it, then writes through `memory.bulk_set`, with verdicts and one hash-only audit row per write.                                                                                                                                       |

3. The handler then links each memory to its evidence, drafts a session digest and
   projects entities.

A session handed off in several calls keeps one digest. Each call builds it from the
keys of the session's stored digest, each read again under the session's identity, and
then from the rows the call wrote, to the same caps of six facts and
`LOOM_MEMORY_SESSION_DIGEST_MAX_INPUT_CHARS` characters. The digest therefore holds the
session's earliest facts, as one call holding the whole session builds it. A stored key
whose row is gone or no longer served is left out, a key whose row was revised gives its
current text, and a call that changes neither the keys nor their text writes nothing. A
call that names no session builds its digest from its own rows.

The conversation is also kept as verbatim chunks, which search returns as `chunk` hits. A
chunk or digest whose text reads as high (a pasted API key, a `password=` assignment,
a card number, an SSN or a stated PIN) is stored as written but never embedded, so search
and `memory.ask` never serve it; `memory.get` on its `chunk:` key does, with a
`memory.sensitive_read` audit row ([sensitivity](../../architecture/security.md#sensitivity)).

`pipeline_steps` reorders or skips steps, or names an in-process step an operator
registered (at most 16; an HTTP `hook.*` step is refused). See the
[extraction pipeline guide](../../guides/extraction-pipeline.md).

**Keys** are minted from a fact's subject and attribute, never its value. A later
session that states the same attribute lands on the same key and revises the row. When
the user asks to forget something, the matching rows are retired and named in
`forgotten` / `forgotten_keys` (a window's latest 50 requests are matched by content). A
request that declares a `source_class` retires only what its own session stored under
that class, from earlier windows: its turns are imported history, said before the
memories other sessions and agents stored since, which it leaves as they are. It relies
on the queue extracting a session's windows in order, which a retry breaks: a window
whose extraction failed is claimed again after its backoff, while the session's later
windows go on, so a request to forget in one of those retires nothing the failed window
stores on its retry. A request with no session, or with agent `*` or `-`, retires
nothing. Its window's own facts under the key stay out of the write either way.

**A stored fact said again** by a later coding capture is dropped when the verifier
finds the memory that states it. `loom.verify_durable` reads the stored memories nearest
each remaining fact: the writer's agent and user, any session, the capture's repository
(its `repo:` tag, or its `project:` tag when it has none; a capture with neither is not
narrowed), never a `high` row, and only served rows with no `valid_to` and no expiry. Only
the first verifier model is sent them. A fact that it lists as stated in full by one of
its own is dropped, and that memory gets one `evidence` usage event instead. A listed fact
stays when an earlier fact the step keeps has its key, so the write sees both statements
of that key. Every fact the step keeps goes on to the
[write-time conflict check](conflicts-and-refusal.md).
A fact with a `valid_at`, a `valid_to` or a `foresight` window is compared with no stored
memory. A `valid_at` equal to the time of the latest timestamped turn the fact cites does
not count: that fact is compared. An `append_only` namespace skips this read.

A fact the text says ended (`valid_to`) takes no stand-in start on or after that end: not
the cited turn's time, the call's `valid_at`, the fact's `temporal_anchor` or the
observation date. With none before the end, the row keeps no `valid_at`, nor its edges
and triples a `valid_from`: the fact held from an unknown time until that end. A start
the extractor stated on or before the end's day is kept, as is a foresight row's; one on
a later day gives way like a stand-in.

**Coding captures** are requests whose `extra_tags` carry `source:claude-code`,
`source:codex` or `source:cursor` (the plugins tag every capture), or a trajectory replay
from the observe plane. Only these run `loom.drop_non_durable` and `loom.verify_durable`.
The rules in `server/memory/domain/durable_facts.py` match sentence shape, not topic words: what
a release changed is kept; whether its CI was green at the time is dropped.

The plugins send a session in windows, each one `memory.set_from_messages` call with
`defer: true`: the turns since the last window before every compaction, at a stop once
40 user and assistant turns follow it or once two do and it is 30 minutes old, and the
rest at the session's end
([what the hooks do](../integrations/claude-code.md#what-the-hooks-do)). A
session that is never ended has had its turns extracted up to its last window. Up to 20
turns before a window ride as `last_messages`, which the extractor reads to resolve a
reference and does not extract again.

A plugin's session capture (a `source:` tag) is extracted with a prompt of its own, at
every capture size. It holds no conversation rule or example, and is under 10,500
characters, less than a fifth of the conversation prompt for an input of either size,
because most captures hold nothing to keep and the prompt is then what the call costs. A
session that made a tested change is sent about 1,200 characters more (the
[fix record](#the-fix-record) rules). What the user states that holds beyond the session is kept: a standing rule, a
preference, a decision, a fact about their setup. What the user asks for the task alone is
not. An option a turn put forward that no user turn decided is one fact with
`"stage": "proposed"`, written as the option, then the hedge: "Move CI caching to a Redis
sidecar — floated by the assistant; the user said maybe later". The parser writes the
hedge in that form whatever punctuation the model used. It reads any stage whose first
word is "proposed" as that stage, and moves a hedge the model wrote after the word
("proposed — floated by the assistant; no user reply") onto a value that holds none. The
write types the fact `decision` and tags it `decision` and `decision:proposed`, so it
reads undecided ([stage and speaker](#stage-and-speaker)). A user turn that puts an option
off ("not now", "leave it for another day") decides nothing: the option stays proposed,
with that reply in its hedge. A user turn that accepts or rejects an option
for the project, an earlier session's too, even as "do it now", is a decision: one fact
citing that turn, which can [adopt](#a-users-decision-adopts-a-stored-idea) the stored
idea. A fact of a session capture that cites no user turn keeps the turns it cites: the
citation repair that re-points a fact to the user turn sharing most of its words leaves
it, because who spoke decides whether an option was decided. Its schema asks for the fields a coding fact uses and for the end of a state the user
bounds (`valid_to`, `foresight`), so a freeze "until Friday" stops being served after that
day. The prompt asks for no `valid_at`, `temporal_confidence`, occurrence record or
`question_topic` on a session capture's fact. The row takes its `valid_at` from the time
of the latest timestamped turn the fact cites, when the fact's `temporal_anchor` names no
other day or time of day; else from the call's own
`valid_at`; else from the fact's `temporal_anchor` when that is not in the future; else
from the observation date. From the work, only knowledge about the codebase that a later
session in the repository can reuse without reading the code again is kept:

- how a behaviour is reached across definitions or files, as one claim for the whole path;
- a relation between definitions that reading one of them does not show;
- an invariant, constraint or pitfall with its reason, and which test constrains a
  definition;
- the cause of a bug in the code as it was before the session's edits.

The rules ask for each claim to name its definitions in backticks beside their file paths,
without line numbers: those names and paths are what the
[code link pass](../../use-cases/memory-linked-to-code.md) links a memory by. What the
session itself edited or added is left out, but for its one [fix record](#the-fix-record):
until it is committed it exists in one working
tree, and the commit history records it afterwards. The task, test results and anything
one lookup answers (where a single name is defined, what one function's text says) are
left out too. An empty fact list from a session capture is an answer: the extractor is not
asked again, and the coverage sweep reads the capture only when the namespace or the call
turns it on. `loom.verify_durable` judges what remains by the same rules. A trajectory
replay is extracted under its own instructions and verified without the codebase rules.

The extractor's `constraint` tag is not stored on a fact of a session capture or of a
trajectory replay, whether the fact is what the session worked out or a rule the user
stated in it: the tag marks a rule that `memory.for_file` prints whole and first for its
files, and only a caller's tag makes a row one. A rule for a file is written with
`memory.set` and the tag, and a tag the caller sends in the capture's `extra_tags` is
kept. A `constraint` tag the extractor was asked for through a namespace category or the
request's `extraction_instructions` is dropped too: only a tag in `extra_tags` is the
caller's.

**The model calls of a session capture** are these:

- one extraction call for each window (a capture within
  `LOOM_MEMORY_EXTRACT_SIZE_SEGMENT_MESSAGES` and `LOOM_MEMORY_EXTRACT_SIZE_SEGMENT_CHARS`
  is one window), asked once more when the provider cut the reply, when it does not
  parse, or when every fact object in it was discarded;
- one relation backfill call after an extraction whose reply left a fact with two or
  more entities and no relation;
- one `loom.verify_durable` call per verify model, when the extraction left a fact other
  than the fix record;
- the coverage sweep and the extraction judge, when the namespace or the call turns them
  on.

`LOOM_MEMORY_EXTRACT_SESSION_CAPTURES=false` turns all of them off: a session capture
then makes no model call, the lowest-cost mode. Nothing the user stated (a rule, a
preference, a decision) and nothing the session worked out (the cause of a bug, a
pitfall) is extracted from it. It leaves what needs no model: a
[fix record stated from the client's names](#the-record-without-a-model), a user fact an
assistant turn states as its premise, what its turns ask to forget, and its turns as
evidence and verbatim chunks. An embedding is not one of these calls: the capture's turns
are still embedded to read the memories near them, and what it stores is embedded as it
is written. Other captures (a conversation, a trajectory replay) are extracted as before.

### A user's decision adopts a stored idea

The verifier is told which of the stored memories it is shown read undecided and were
written by the capture's own writer, under any spelling of that principal: one person
never adopts another's idea. Each fact is shown with its speaker, `[user]`, `[assistant]`
or `[mixed]` (it cites a turn of each), and `[proposed]` for an option. The verifier lists
a fact marked `[user]` or `[mixed]` that decides one of those memories for the project,
never for the task alone; a rejection that keeps a decided choice names the rejected idea.
A fact a user turn said that is listed against the nearest such memory among its own
adopts it: the write revises that row into a new version of the same row, the decision as
its value, without `decision:proposed`, its `source_role:` tags joined with the user's, so
it reads decided and loads at session start. The reply's `adopted` counts these, and the
adopting turns are linked as the row's evidence. A fact the assistant alone said, or an
option, that is listed against an idea is a restatement: it is dropped `already_stored`
and the idea gets one `evidence` usage event. A listed fact that cites no turn keeps the
verdict it had without the listing. A capture with no writer identity, an inline call to a
server without sign-in, adopts nothing.

A listing overrides a non-durable drop, since a user's decision of an earlier idea is no
narration of the session, but never a fold. A paraphrase, or a statement the session
itself replaced, hands its listing to the fact that carries the claim, even when the
verifier also dropped it. A fact the verifier dropped that a listing revives takes over
the facts folded into it as a kept fact would: a fact the verifier kept beside it is not
written once it adopts. Of two facts aimed at one idea, the one citing the latest turn
adopts it, the user's last word. The other keeps the verdict it had without the listing,
as does a fact that only inherited a listing and cannot adopt.

The decision is written as a new fact instead when the row was deleted, decided, pinned,
attested or locked since the verifier read it, when the namespace's
[review rule](./writing.md#the-review-rule) covers the capture's writer (or the rule
cannot be read), when the capture is
[held for its writer's review](#held-for-the-writers-review) or declares a `source_class`
(the revision would keep the stored row's class and tags), and when the revision is
refused or fails before its version is in. The
revision is refused as a pipeline's is ([conflicts](conflicts-and-refusal.md)): next to
another memory that would make it a duplicate, a merge, a refinement or a conflict, or
with a pinned contradiction. Beside a peer that only the conflict resolver would judge, it
is written, and the resolver owes the pair a judgement. A refused or failed adoption is
counted under the stage `extract.adopt`.

### The fix record

A session that changed code and saw its tests pass leaves one more memory, the fix record:
the cause, the definitions it changed beside their files, and the test commands that
passed.

```text
`Request.__init__` in http/request.py indexed the result of `parse_header` in
http/parse.py without a None check, so a None from `parse_header` crashed request
construction. Fixed in `parse_header` in http/parse.py and `test_empty_header`. Tests
passed after the change: `pytest tests/test_parse.py -q`.
```

A session capture holds what the user and the assistant said and no tool call, so what
the session changed and which command ran its tests are read from elsewhere. The record
is written only for a session that changed a file other than a test and whose last test
run after its last change passed.

**What the session changed.** The plugins send it with the capture, as `changed_files`:
the files of the checkout that differ from their state when the session began, each with
the time it was last written. They are the files `git diff --name-only` lists against the
newest commit made before the session began (so what the session committed counts) and
the untracked files git does not ignore, without the ones last written before the
session. A tracked file of code (by its extension: a document, configuration and a file
without one carry none) also carries `definitions`: at most four names of the
definitions its changed lines are in, read from `git diff -U0` against that commit (the
definition git prints in each hunk header, and each added line that opens one). Git
prints the nearest line above the change that starts in the first column, so a change
inside a method is named by its class unless the repository sets a diff driver for the
language, and a change to module-level code below a function is named by that function.
A file left dirty before the session that the session wrote again names the definitions
of both changes. Paths, times and names are sent, never content. From that list:

- one of the files must not be a test (a `tests/` or `spec/` directory, a test-named
  file), and the record must name one of those. A file a test run itself wrote and git
  does not ignore (`.coverage`, a report) is one of them, so a session that changed
  nothing else but tests is asked for a record, and one that names only a test file is
  left out;
- the session's test runs are the ones seen no earlier than the second the last of the
  files was written, so a run seen in the same second as the last write counts as after
  it;
- which tool wrote a file does not matter: an edit tool, `sed -i`, a here-document,
  `git apply`;
- an edit that left no file changed does not count: a test file changed for a run and
  put back after it;
- a file that a pull, a merge, a rebase or a branch switch rewrote during the session
  counts as changed by it;
- a file of another repository inside the checkout (a submodule, a nested clone, a linked
  worktree) is not in the list, since git names that repository's folder and not its
  files.

A capture carries no `changed_files` when it comes from another client, and from a
plugin when:

- it is a window sent before the session's end, when what the session changed is not
  known yet; a session whose last turns went in such a window sends nothing at its end;
- the session's folder is not a checkout, no commit is older than the session, or a git
  call fails;
- the session's transcript is longer than 8 MB: the plugin reads its last 8 MB, which
  show neither when the session began nor every edit-tool call;
- a changed file was deleted, or more than 50 files changed;
- another repository's folder inside the checkout was itself written during the session;
- an edit tool wrote a file the list would leave out: one outside the checkout (a plan
  or a note under the home folder), one git ignores, or one of another repository inside
  it. The plugins read the edit-tool calls from a Claude Code transcript, so a Codex
  session's list is sent without this check.

Without the list, the session's changes are its edit-tool calls among its tool
observations, each for the file the tool was given (the first file of a patch that
changes several), and its test runs are the ones after the last such call. Such a call
does not count as a change when the file was created after the session's last test run
of any kind: a script that packages the patch, a note or an output file, inside the
checkout or outside it. No test run loaded such a file, so writing it leaves the last
passing run in place, and a record that names it is left out. The server reads the
creation from the tool's result: Claude Code's `Write` answers `create` for a file that
was not there, and for an empty one that was. Any other call counts as a change: one
whose result does not say that it created the file, one on a file that held text, one on
a file created before the last run.

A file changed through the shell is then not seen: a session that edits only that way
gets no record, and after a shell change that follows the last passing run the record
still says the tests passed. It says so too when a file of code is created, or an empty
one filled, after that run; the record then names neither.

**What ran its tests.** The test runs are read from the session's tool observations
(`observe.record`, which the plugins send after each tool call), in the order of the
calls. A command is a test run when it names a runner (`pytest`, `tox`, `go test`,
`npm test`, a `runtests.py`), or when what it printed closes with a runner's summary:
unittest's `Ran 3 tests in 0.2s`, counts beside the time the run took (`2 passed in
0.03s`, `tests finished: 61 passed, 2 expected to fail, in 2.73 seconds`), or `3 tests, 0
failures`. A project's own runner script and a runner started from `python -c` are test
runs that way. A script that prints `All tests passed` and no such summary is not one:
what it ran is not known, so its success writes no record and its failure after the last
passing run takes none away.

A command that only shows text is not a test run by what it prints, since the summary in
its output is an earlier run's: `tail -3 /tmp/test.log`, a `git diff` of a test file. That
is a command whose every part, between `;`, `&&`, `||`, `|` and line ends, starts with
`cat`, `tail`, `head`, `less`, `more`, `grep`, `rg`, `wc`, `ls`, `git`, `sed -n`, `echo`,
`cd`, `sleep` or `wait`, and a tool call whose input names no command (a poll of a
background command's output). The braces of a group are no command of their own:
`{ cat a.log; } 2>&1 | tail -5` only shows text.

The command may stand on one line or several. A line that a backslash continues is one
with the next, and the text of a here-document is no part of it. Comment lines are taken
out before anything reads the command: one is no part of it, names no runner and is not
listed. A line that starts with `#` after a line that a backslash continues is left: the
shell reads it as the end of that line. Of a comment line that holds the cut of a command
too long to be kept whole, the text before the cut is taken out and what follows is left:
the kept end of the command may be the run. A line of quoted text or of a here-document
that starts with `#` is read as a comment line. Where no line is the end word of a
here-document, the lines after its sign are parts of the command too: they may hold a run
(`grep -c "<<EOF" run.sh` above `./run_tests.sh`).

A part that waits for a background run to end is read like one that shows text: one that
starts with `pgrep`, `ps`, `kill -0`, `test`, `[`, `true`, `:` or `break`. The words of a
loop or a condition may stand before a part that shows text or waits: `until`, `while`,
`do`, `if`, `then`, `else`, `elif` and `!`. So may a time limit (`timeout 60`). A script
handed to a shell is read as the command's own parts, the shell named by its path or not
(`bash -c '...'`, `/bin/sh -c '...'`). Quoted text whose closing quote does not end its
word is not read as the script (`bash -c 'cd '\''my repo'\'' && ./run'`). A part that
starts with `for ... in`, `done` or `fi` runs nothing, whatever follows on it. Nor does a
`do`, `then`, `else` or `{` that ends its line. `until grep -q ok t.log; do sleep 5; done`
and `while kill -0 $PID; do sleep 5; done` run no test.

A comment after `do`, `then` or `else` on its line (`do # poll`), an option of `timeout`
(`timeout -k 5 110`) and a subshell around the loop (`(until ...; done; tail t.log)`) are
not read: a loop written with one is read as a run. So is one whose `|` or `;` follows a
backslash outside quoted text: it ends its part like any other (`grep -E passed\|failed`).
A substitution inside a part that shows text or waits is not read:
`for l in "$(./run_tests.sh | tail -2)"; do echo "$l"; done` is no run, as
`echo "$(./run_tests.sh)"` is none.

A summary shown any other way (`python -c`, a script that prints a log, a loop built of
other commands) is read as a run, and the record then lists a pass that may have been seen
before the last change. A command that names a runner is a run whatever its parts start
with: `echo "$(pytest -q)"` runs the tests, and a loop that waits on the runner's name
(`pgrep -f pytest`) is listed too.

A run made with the change stashed is not a run of it: between `git stash` and
`git stash pop` the tests run on the tree without the change. The last `git stash` command
before a runner decides. It is read in a script handed to a shell as well, and in quoted
text that holds the run, where the command names no runner outside it
(`echo "$(git stash; pytest -q; git stash pop)"`). `pop`, `apply` and `branch` bring the
change back, and `list`, `show`, `drop`, `clear`, `create`, `store`, `export` and `import`
leave the tree as it is. Any other is read as putting the change away, including a stash
of a part of it (`--keep-index`, a path). The words of a comment after a command on its
line are no stash command (`cd repo  # git stash was dropped`).

A command whose every runner follows a stash that put the change away lists no command and
is no run. One with a runner on the change and another off it
(`pytest -q; git stash; pytest -q`, or a runner on each side of a `git stash pop`) has no
verdict, like a run whose result was not seen. Neither has one with a part that does more
than show text after the stash is brought back, which may be a run of the change that
names no runner (`git stash; pytest -q; git stash pop; bin/test core`). Such a part before
the stash is not read: `bin/test core; git stash; pytest -q; git stash pop` is no run.

A command that names no runner may have run its tests before or after any of its stash
commands, so it has no verdict where one of them puts the change away. Nor has a command
too long to be kept whole that keeps such a stash: it may be the words of a comment whose
start was cut, or be brought back in the part that was cut. Where the runner stands only
in quoted text, a `;` or `|` in quoted text after the stash is brought back ends a part
too, so `echo "restored; ok"` there leaves the command without a verdict. A session whose
last run has no verdict gets no record: that run takes the place of a pass before it,
where a command that is no run leaves the pass as the last run.

Where the client reports the changed files, `git stash pop` writes them again: a pass seen
before that command is then before the last change, and only a run after the pop bears a
record out. Only the command that runs the tests is read, without the text of a
here-document. A stash made by an earlier tool call is not followed. Neither is a
`git checkout`, `git restore` or `git reset` that takes the change out of the tree, so a
run after one is listed.

The last run must show the summary a runner closes a clean run with: `2 passed`,
unittest's `OK`, `# fail 0`, `Tests: 2 passed`, `3 examples, 0 failures`, or counts with a
duration and no failure among them, also in colour. A line a runner prints for one test,
file or package (`ok 1 - adds`, `PASS src/a.test.js`, `ok  pkg/a 0.2s`) is not one, since a
failure may follow it. `test result: ok` and `3 passing`, which a failure may follow too,
count only when the stored output was not cut. In an output that was cut, the summary is
read only after the last cut: one ahead of it may be an earlier command's (`pytest a &&
pytest b`). A session gets no record, and its extraction prompt is the one above,
unchanged, when:

- it changed nothing but tests, ran no test after its last change, its last test run
  failed or has no verdict (as with a run on the change and another off it, above), or
  it sent no observations;
- the summary of its last run is not in the stored output. The plugins store the last
  800 characters of what a command printed, from a line start, and the server the start
  and the end of a longer output a client sends whole. A runner that prints more than
  that after its verdict (a line for each of many parallel workers) shows no pass;
- the output of its last run was cut and its command may have run the tests again after
  a run that failed, whose failure is then in the part that was not stored. That is a
  command with a loop (`for`, `while`, `until`), whatever the loop runs, or with two runs
  that anything but `&&` joins, as in `pytest a; pytest b`, or that `&&` joins after a
  piped run, as in `pytest a | tail -5 && pytest b`, where the pipe hides the first run's
  status. A run is a pipeline (the commands that `|` joins, which run once, together)
  with a command that names a runner and does more than show text. In a command that
  names no runner outside quoted text (a project's own script, a runner started from
  `python -c`), every pipeline that does more than show text counts as a run, since any
  of them may be the one: `bin/test a; bin/test b` gets no record from a cut output, and
  neither does `export X=1; bin/test a` or
  `source venv/bin/activate; bin/test a | tail -30`. With `&&` in place of `;` the last
  two get one. Quoted text is not read, except the script that `sh -c` or `bash -lc` is
  handed, and a script that one hands to a shell in turn, three deep;
- its runner prints no closing summary for the run (`go test` prints one line per
  package).

The calls are ordered by the time the client saw each one (`observed_at`), in whole
seconds, and by their arrival when the client sends no time. Two calls of the same second
are read in the order they were written until `observe.crystallize` queues them, and in
no known order after it. An observation that never arrived is not known to be missing:
when it is the failing run after the last passing one, the record still says the tests
passed.

For a session that qualifies, the extraction call is asked for one fact tagged
`fix-record`: the cause in the code as it was before the edits, then "Fixed in" and each
changed definition in backticks beside its file. The record is then checked and completed
without a model:

- at most one per session, the last one the extractor wrote;
- it names a file the session changed (from a plugin's list, one that is not a test) and
  at least one definition in backticks, and holds no code fence and no line that starts
  with `-` or `+`;
- in a capture without `changed_files`, it names no file the session created after its
  last test run;
- its `files` are the paths its own text names, so the
  [code link pass](../../use-cases/memory-linked-to-code.md) links it to the definitions
  in them, follows their renames and marks it when they change
  ([when it is linked](#the-record-and-the-code-on-trunk));
- its key is `fix_record_`, the definitions after the last "Fixed in", and a hash of
  them, of the files that clause names, of the capture's `repo:` tags (its `project:`
  tags when it has none) and of the session: the key is one session's fix of those
  definitions, and no other session's record has it
  ([two records of the same code](#two-records-of-the-same-code));
- its last sentence lists up to three test commands that passed after the last change.
  A shell tool's argv array is listed as the command it runs, without a leading `sh -c`
  or `bash -lc`. A command of several lines is listed by its lines that run tests,
  without the text of a here-document, and a run whose runner is named only inside such
  text counts as a run and is not listed: a session whose only passing run is one gets
  no record. A run known by its summary alone is listed by all its lines outside such
  text. The plugins keep both ends of a command longer than 800 characters. Of a line
  that holds the cut, the whole words before it are listed when they name the runner
  (the cut may fall inside the last word), and nothing of it otherwise. Nothing checks
  that those tests exercise the changed definitions.

A record that fails a check is not written. Its cause, the text before "Fixed in", stays
among the capture's facts, since the extractor was told to state it nowhere else, and is
tagged as a claim the session's change ended
([facts the session's change ended](#facts-the-sessions-change-ended)). A cause that
holds a code fence or a line that starts with `-` or `+` is not kept either.

When the extractor's reply leaves no record (it wrote none, or none that passed the
checks), the record is the one [stated without a model](#the-record-without-a-model),
unless the session already holds a fix record from an earlier capture, deleted or not.
The stated record has the key of a record that names the same definitions in the same
files, so it would revise one that states a cause and bring back one its writer deleted.
When the session's records cannot be read, none is stated, and the capture notes
`fix_record_unread` among its degraded effects. A deployment that asks no extractor does
not hold the record back: every record of a session there is a stated one, and a later
capture of the session revises it.

`loom.verify_durable` is not shown the record: its rules drop a report of an edit, and the
session's tool calls are what vouch for this one. `loom.drop_recall_echoes` and
`loom.drop_session_echoes` keep it too: it names every changed definition, and a session
often asked Loom for one of them before it changed it. A capture whose only fact is the record
makes no verifier call. A fact tagged `fix-record` in any other capture, such as a
trajectory replay, is judged like every fact. The record is written through
`memory.bulk_set` like every extracted fact, with the capture's actor and source class.

#### The record without a model

On a deployment with `LOOM_MEMORY_EXTRACT_SESSION_CAPTURES=false` no extractor is asked
for the record, and on any deployment the extractor may leave none. When the capture's
client named the definitions the change is in (the `definitions` of its `changed_files`),
the record is then stated from them, at most six files and four names of each, and from
the commands that passed:

```text
Fixed in `parse_header` and `Parser` in http/parse.py. Tests passed after the change:
`pytest tests/test_parse.py -q`.
```

The files stated are the ones a call of the session's edit tool names, when the session
made such a call: a file that a pull, a merge or a branch switch rewrote during the
session is among the changed files with the definitions of other people's commits, and
is left out. A session with no edit-tool call wrote its change with a command, and every
changed file's names are stated. A session whose edit-tool calls name none of the changed
files (an edit put back) states no record.

It says where the change is and which tests passed on it. It does not say what was asked
or what the cause was, and it quotes no turn of the session, whatever kind of change the
session made: "Fixed in" is the phrase every record names its definitions after. It
cites no turn either, so it is linked to its evidence like any fact the extractor left
uncited: to the turns that name its definitions or its files, else to the whole window,
and counted in the `evidence.link` drop ledger as a fallback. It carries the tags
`fix-record` and `code`, and is checked, keyed and
[marked](#facts-the-sessions-change-ended) like the record a model writes. A name
or a path that cannot stand in such a sentence (a space, a backtick) is left out, and a
record left with no definition is not written. A default deployment uses the names
only for a session its extractor left no record of: the extractor's record states the
cause.

#### The record and the code on trunk

The code link pass links a memory against the repository's trunk, and a record is
written when its session ends, which is usually before its change is merged. Trunk then
has the definitions after "Fixed in" as they were before the change, or does not define
them yet. Those names wait, as
[pending names](../../concepts/memory.md#memories-linked-to-code) do. The change is one
event for the record: its names are linked together at the first indexed commit that
shows it, which is the first whose text of one of those definitions is not the one trunk
had when the record was first read (or that defines one at all), or the first that has
in its history the commit the record names (`change:<commit>`):

| When                                                                               | What the record reads                                                                                                                                                                                                                                                                                |
| ---------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Before the change is merged                                                        | The definitions that only its cause names are linked as trunk has them, and each file whose only named definitions wait gets a file link. The waiting names are not served.                                                                                                                          |
| Once the change is on trunk                                                        | Each definition after "Fixed in" is linked `fresh` at that commit, also one whose own text the commit left as it was. A file after "Fixed in" with no such link is read again at that commit, and a name there that is no one definition (a class two of the files define, an attribute) is dropped. |
| After a later edit                                                                 | `changed`, as for any memory.                                                                                                                                                                                                                                                                        |
| The change is not on trunk within `memory_code_links_pending_days` (14 by default) | The names are dropped, and the record keeps its other links.                                                                                                                                                                                                                                         |

A commit that changes the file and leaves the definitions' text as it was is not the
change. Without a commit the record names, trunk's text is the only evidence read: an
edit of one of the definitions by someone else that lands first is taken for the change,
and the record's own change then reads `changed`. A record whose change was already on
trunk when the pass first read it (the session merged it before it ended) is linked at
once when it names the commit and trunk has that commit; one that names none, or whose
change reached trunk as another commit (a squash merge), waits for the next edit of
those definitions, and is linked to its files until then. A record none of whose names
is a definition on trunk is never seen to land without a commit: its files read
`changed` once its change is there. A record rewritten after its names were linked is
linked like any rewritten memory, at the head of that time.

#### Facts the session's change ended

Most of what a capture keeps holds after its session's own change: how a behaviour is
reached, what has to change together, an invariant and its reason. Two kinds of fact do
not: the cause of a bug the session then fixed, which is stated as the code was before
the session's edits, in the present tense, and the fix record, which says what the
session changed. Once that change is in a checkout, such a fact describes code that is
no longer there.

The extractor reads the claim beside the session's change, so it decides: the
coding-session prompt asks it to tag a claim that the session's edits made untrue with
`session-change`, and no claim that still holds with them applied. The tag stays on a
fact whose own text names a file the session changed (a file that is no test), which is
the evidence of a change that the session's tool calls give, and is taken off any other.
A file that only a turn the fact cites names does not count: the claim may be about
another file. The fix record gets the tag too, and so does the cause of a record that is
not written, each when its own text names such a file. A record that names only a test
file among the session's edits, which a capture without `changed_files` can write, is
not marked. The changed files are the ones the fix record reads, `changed_files` or the
session's edit-tool calls, whether or not a test run passed after them. The text names a
file by a path relative to the repository, or by the path from the root of the file
system that the session's edit tool was given for it. A fact about a changed file that
the extractor did not tag is not marked.

A capture's client that knows which commit holds the session's change sends it as the
tag `change:<commit>` in `extra_tags` (a full commit id; any other text names none), and
the marked facts carry it, no other fact of the capture. The
Claude Code plugin sends the checkout's `HEAD` when the session changed files, nothing in
the checkout is modified or untracked at its end, and `HEAD`'s history has a commit made
since the session began that touches every file the session's edit tool wrote. A session
that commits its change on one branch and ends on another that lacks it sends no commit,
and neither does one whose transcript shows no edit-tool call, which is every Codex
session: the hook does not read Codex's patch tool.

No read leaves such a memory out: a checkout is the caller's, and Loom does not see it.
[`context.pack`](../../reference/operations/context.md#contextpack) says what it knows:

- the line of a marked memory carries `changed_in=<commit>` (twelve characters), or
  `changed_in=unknown` when no commit was sent, and the memories block opens with one
  sentence on what the label means;
- `section_meta.memories.session_changes` lists, by citation, each marked record it
  serves: `commit`, and for a fix record `fixed`, what to state of it in a checkout that
  has the commit: its text from "Fixed in" on, or the excerpt its line shows when the
  excerpt does not hold the whole record. `<` and `>` are escaped in it as in the line.

A client that holds the checkout decides with them. Before a prompt, the plugins ask git
whether `HEAD` has the commit in its history (`git merge-base --is-ancestor`, once for
each commit, a second at most for all of them; a commit git does not answer for in that
time counts as one `HEAD` does not have): a marked fact whose commit it has is not added
to the prompt, a fix record
whose commit it has is added as its `fixed` text in one line (`fixed_in=<commit>, which
this checkout holds`), and a marked record with no commit, or one the checkout does not
have, is added after the records that are not marked. `memory.search` and `loom_search`
serve the memory as written. `memory.for_file` opens a fix record's line, when the line
is cut before the end of its "Fixed in" clause, by saying which of the definitions the
clause names the index finds in the file, that the fix is recorded and not seen there,
or only that it is recorded when the record's links cannot tell
([tags, entities and files](../../concepts/memory.md#tags-entities-and-files)).

Beside `session_changes`, `section_meta.memories.code_places` lists, by citation, the
code each record served is linked to and was found at (a link in state `fresh`, `moved`
or `changed`): `path`, `name` and `code_namespace`, each place once. A place is listed
only for a record that
[`memory.for_file`](../../reference/operations/memory.md#memoryfor_file) reads for that
file: one in the request's namespace, or in the code namespace the link is in. A record
with more than six places is listed with none, and the key is absent when no record
served has a place.

Before a prompt, the plugins shorten a listed record to one line, its key and its file,
when the checkout holds one of its paths as a file, that place is in the code namespace
of the checkout's own repository, and the prompt names none of its places. A prompt
names a place by its path, its file name, or the last segment of its definition's name
when that has four characters or more, in any letter case and not inside a longer
identifier. `memory.for_file` gives the record, as one line of 220 characters at most
under its key, at a local read or an edit of that file. A prompt that asks memory, a
session with `LOOM_FILE_CONTEXT=off`, a directory that is no checkout with a remote and
a record no longer than the line get the record whole at the prompt
([what a prompt gets](../integrations/claude-code.md#what-a-prompt-gets)).

What the mark does not cover:

- The tag is the extractor's reading of the session. A cause it does not tag is served
  as written in every checkout.
- No test run has to pass for the mark. A session whose last test run after its change
  failed is marked like any other: a claim the extractor tagged there carries the mark,
  and the commit when the session committed its work, so a prompt in a checkout with
  that commit does not get it, although no run shows the defect gone.
- A session that ends with a modified or untracked file names no commit, and its marked
  facts read `changed_in=unknown`. So does one that ends on a branch without its own
  commit, one whose change is spread over commits of which none touches every file its
  edit tool wrote, and one that changed files only through a command. A later capture
  of the same session that states a fact in the same words reinforces the stored row
  and leaves its tags as they are, so it does not add the commit.
- The plugin names `HEAD` from the files a commit touches, not from their content. A
  session that commits its change on one branch and ends on another, where a commit
  made since the session began touches every file its edit tool wrote, names that
  branch's tip, which may lack the change.
- The commit is the one the session made. A change that reaches a later checkout as
  another commit (a squash merge, an amended or rebased commit) is not in that
  checkout's history, so the record is added as written, after the unmarked ones.
- `changed_files` holds every file written in the checkout during the session, also by
  a pull, a merge, a rebase or a branch switch, so a tagged fact about such a file is
  marked as well.

#### Two records of the same code

The key holds the session, so a later session that fixes another bug in the same
definitions writes a second record, and no rule about a shared key joins the two: under
`newest_wins` the later one does not retire the earlier one, and the shared-key mark of
`auto_reinforce` and `manual_review` has nothing to mark. A plugin's capture names no
user, so that mark would not apply to it in any case. The write compares a record with
the stored rows by text, as it does any memory
([conflicts and refusal](conflicts-and-refusal.md)):

| Policy                     | A record close in text to an earlier session's record                                                                                                                                              |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `auto_reinforce` (default) | Both are flagged `conflicted` and stay served. The conflict resolver clears a compatible pair and retires the earlier one only for an update it is sure of.                                        |
| `manual_review`            | Both are flagged and stay served. The conflict resolver clears a compatible pair and retires neither.                                                                                              |
| `newest_wins`              | No key is shared, so nothing is retired by key. By text, as under `auto_reinforce`; a record that is the earlier one's sentence with one value replaced retires it (`refines`), as for any memory. |
| `append_only`              | Each is written with no verdict.                                                                                                                                                                   |

Two sessions that record the same fix leave two rows unless that check finds the later
one a merge or a duplicate: `loom.verify_durable`, whose restatement check reinforces a
stored memory in place of a new row, never sees a record. A later capture of the same
session has the same key and identity, so it writes no second row: another wording
revises the session's row.

## Rules the assistant states about itself

A chat bot's replies carry rules about its own behaviour: "I escalate any refund over
$500 to a human", "I always answer in bullet points". With
`LOOM_MEMORY_EXTRACT_AGENT_LEARNINGS` on (off by default; a live setting:
`loom settings set memory_extract_agent_learnings true` turns it on without a
restart, see [runtime settings](../../operations/runtime-settings.md)), the extraction
call also returns these, marked `"about": "agent"`, at no extra model call. The setting
is the only way on: a request's `agent_learnings=false` turns it off for that call, and
`agent_learnings=true` while the setting is off is ignored and named in `ignored_args`
(and the `X-Loom-Ignored-Args` header). A request that declares a `source_class` files
none, and its `agent_learnings=true` is ignored the same way: an approved rule is stored
`extracted`, above the class the request declared. It adds a block to the extraction
prompt. Turn it on, and review `assistant_turn` candidates, only once no replica runs a
build without it: an older build does not erase `loom.learnings_supporters`, and on promote
it writes the bot's rule as the approver's own memory
([rolling upgrades](../../architecture/rolling-upgrades.md)). Before rolling back to
such a build, turn it off, then delete the rows of `loom.learnings_supporters`, where
users' quotes live (an older build's erasure does not cover that table), and the
`assistant_turn` candidates
(`ALTER TABLE loom.learnings_queue DELETE WHERE source_kind = 'assistant_turn'`).
Coding captures never use it.

Behaviour the assistant agrees to at the user's request is the user's preference, not a
rule of the bot: "always answer me in French" answered with "I will always answer you in
French" is a memory about the user. The extraction prompt says so, and no check after
it reads the user's request: a rule the model still returns for such a request is filed,
and the reviewer rejects it.

Such a rule is never written as a memory. An end user can talk a bot into saying
anything, and a memory at the agent's level would reach every user of the bot. The rule
becomes a pending `assistant_turn` candidate in the
[learnings review queue](./procedures-and-learnings.md#learnings-review-queue) for the
request's `(org, namespace, agent)`:

- A candidate is keyed by the agent, the rule's memory key and its text, with only case
  and spacing folded and a trailing period dropped. A different rule under the same key
  is a separate candidate, so a first wording never collects the support of a later
  one. The same rule worded differently in another session is a separate candidate too,
  so wording drift splits its support. The extractor's key rewrites leave a rule's key
  alone. While a bot's rule promoted to knowledge is served, no new candidate is filed
  for that bot under that key: a promoted rule is served back to the bot, which
  restates it in its own words, and each restatement would otherwise wait for review
  again. The skip is counted in `loom.memory_drops` (stage `learnings.file`, reason
  `already_promoted`). Only a knowledge promotion stops new filings under its key: a
  rule promoted with `destination="memory"` leaves no `learning://<candidate_id>`
  document, so each restatement of it is filed as a new candidate. To revise a promoted
  rule, delete its `learning://<candidate_id>` document with `knowledge.delete`: a new
  wording under its key is then filed as a new candidate; the promoted wording itself
  stays decided and its restatements are counted under reason `decided`. Rejecting a promoted rule
  leaves its document, so the rule is still served and still stops new filings; delete
  the document to stop serving it. A rule rejected before any promotion is never served
  back, so it stops only its own wording: a different rule under its key is still filed.
- The candidate row holds the rule and no user's words. Each session that states it adds
  a row to `loom.learnings_supporters` with the end user, the session and that user's
  own quotes: the user turn before the cited assistant turn (up to 200 characters) and
  the rule as said, the span the extractor cited when a cited assistant turn contains
  it, else that assistant turn (up to 400). A rule whose `source_message_indices` name no
  assistant turn is not something the assistant said: it is never filed, and the drop is
  counted in `loom.memory_drops` (stage `learnings.file`, reason `no_assistant_turn`).
  A rule that reads as high is never filed either, and the drop is counted
  under reason `sensitive`; nor is one that matches a blacklist pattern. A quote that
  does either is stored blank. The supporter row is written first, then the candidate
  row again, at version 1, with every new supporter. So an erasure that deletes a
  pending candidate mid-filing never leaves that supporter without it. A review always
  writes a newer version, so the rewrite never undoes a decision, and a decided
  candidate takes no new supporters: its restatement is counted in `loom.memory_drops`
  under reason `decided`, so a rejected rule that keeps coming back shows there.
  A restatement after the first filing never changes the candidate's text; two
  sessions that first file the same rule at once, differing only in case or a
  trailing period, leave either wording.
- `learnings.list` shows the earliest remaining supporter's quotes as the `rationale`.
  A user erasure deletes that user's supporter rows, so the next supporter's quotes
  show. A candidate left with none is deleted when pending; when decided, it keeps its
  decision with the rule blanked.
- Support never promotes a candidate. An admin's `learnings.review` does. By default
  the rule is published to the namespace's knowledge (`learning://<candidate_id>`,
  tagged `agent:<agent>`; the tag names the bot, and the document's author is the
  reviewer). The agent reads that serve knowledge serve it to that bot only, for
  every user, a user bounded to their own rows included: `context.pack` with
  `include_knowledge`, `memory.stack`, `loom_search` and `memory.ask` (its knowledge
  passages and its whole-document route). Another agent in the
  namespace is not served it. Over HTTP, a namespace-wide read (agent `*`, the
  `memory.ask` default) spans every agent and is served every bot's rules; a read under
  no agent (`-`, the `loom_search` default) is served no rule promoted for a named bot,
  so a bot names its agent there. Over MCP an unnamed `agent` is the client's
  (`claude-code`, ...), so those reads serve that agent's rules. A rule filed for every
  agent (`-`) carries no agent tag and is served to every read. `knowledge.search` is
  not filtered by agent; a bot finds its own rules with
  `knowledge.search(tags=["agent:<agent>"])`.
  `destination="memory"` writes the agent's memory row instead (`user_id` `-`,
  `source_trace` `learning:<candidate_id>`), which namespace-wide reads find and a read
  bounded to one user does not.
- A token pinned to one end user (`read_user_id`) files for the agent it names, never the
  body's `agent`; any other token, an `own_user` token without a pin included, files for
  the body's `agent`.
  An end-user token names the agent its issuer signed (its `agent` claim). A token Loom
  mints names no agent, so one pinned with `--read-user-id` files no bot's rule. Its
  reads are served that agent's rules the same way, and no rule promoted for a named
  bot when it names none (a rule for every agent is still served): a bot that needs
  its own promoted rules for a user reads with an end-user token signed for it, or
  with an unpinned token.

`learning_candidates` in the response counts the rules that wrote a new candidate or this
session's support of one. A failed queue
write is named in `pipeline_errors` and the rule is dropped.

## User corrections

A capture that counts user corrections (it sends `count_user_corrections: true` and every
[switch](user-corrections.md#switches) is on) makes a second model call at the same time
as its extraction, the corrections call, with the extraction model and a prompt of its own:
the user turns that answer an assistant turn, each after the end of that assistant turn,
and the memories a correction can name, among them the heads of up to 8 memories the
session was served (from `served_keys` and the run's read receipts). The extraction itself
is sent the same prompt and the same input as for any other capture, and every step after
it reads the nearest rows only. A corrections call that fails costs the capture its
corrections, never its facts. The capture records what the call lists as private events
([user corrections](user-corrections.md)).

## Echoes: `session_values`

Most junk in session captures is the session repeating what Loom already told it. Two
steps drop it:

- `loom.drop_recall_echoes` drops a fact whose value names another memory key of the
  namespace ("You live in Ujjain, saved in Loom as `where_i_live`"): the assistant recalling
  that memory. A fact that names its own key is that key's rewrite and is kept.
- `loom.drop_session_echoes` drops a fact that quotes `session_values`: up to 100 strings
  of text the session's Loom calls carried (values written, queries, results). The field
  is not in the MCP schema.

The Claude Code and Codex plugins send `session_values` with a capture. A custom
client should too; otherwise a session that asked "what do I drink?" writes the answer
back as a new fact. A coding capture's fact that a stored memory already states is dropped
by `loom.verify_durable`, which reinforces that memory.
See [Claude Code](../integrations/claude-code.md).

## Fact quality on the read side

A deterministic classifier (`server/memory/domain/fact_quality.py`) runs on agent-facing reads
(`loom_search`'s memory section and `context.pack`'s memories, through the
`quality_filter` field of `memory.search`). It leaves out trajectory steps, session
narration, generic tool hints, code locations the code index answers exactly, probe or
placeholder writes, one-moment status, and restatements of a higher-ranked fact. Nothing
is deleted.

To clean stored rows, `loom demote-activity-narration` demotes (confidence × 0.25) or
labels them through `memory.apply`. It is a dry run without `--apply`;
`--classifier fact_quality` applies every junk class; keys an agent read by name in the
last `--days` are left alone. It never deletes.

## Inline or deferred

| Mode                 | Call                                         | Returns                                      | Use when                                                                                                                                      |
| -------------------- | -------------------------------------------- | -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Inline               | `defer` unset (the default) or `defer=false` | `written[]` with each row's key and verdict  | You need the keys back: typed-record extraction, tests, polling backfills.                                                                    |
| Deferred             | `defer=true`                                 | `deferred=true`, `queue_id`, empty `written` | The agent's hot path. Stored in `loom.memory_extraction_queue` (`loom.jobs` under Postgres).                                                  |
| Deferred by operator | `LOOM_EXTRACTION_DEFER_AGENTS`               | as deferred, `deferred_by="allowlist"`       | Force named agents (or `*` = every service account) that do not send `defer` onto the queue; an explicit `defer=false` still extracts inline. |

A deferred call is answered 503 `EXTRACTION_QUEUE_UNAVAILABLE` when the queue could not
confirm the request stored, and 422 when the queue refuses it (content the refusal policy
refuses, or a name the store cannot hold), which a resend does not change.

The `extraction_queue` worker replays a deferred request through the same handler. A failed
replay waits 15 seconds, then 1, 5 and 30 minutes between attempts, and after
`LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS` (8) becomes `failed` with `last_error`. A model
provider or gateway that cannot be reached (no connection, a timeout, 502, 503 or 504)
spends no attempt, except a read timeout from a `local` model server, which answered too
slowly for that request; on a `local` provider a replay cut short, at the pass deadline
(`LOOM_EXTRACTION_QUEUE_MAX_PASS_SECONDS`) or by a shutdown, spends one too. A replay whose
model call is held (the org's model calls switched off, or the enqueuer's identity refused
or asked to wait by the gateway), or whose org is found with no room for a memory before the
model call, becomes `held` with the reason until the hold ends, also with no attempt spent;
meanwhile the worker claims other work, none of that enqueuer's requests in the namespace
(under the Postgres authority, one queued during the hold is claimed once and held with it).
A replay that extracts a fact its writer deleted skips that fact, writes the others and ends
`done`. A request still waiting a day before the queue's 30-day TTL is dropped with a
`loom.memory_drops` record. `memory.extraction_status` reports batches by `queue_id` or
`status` (`pending`, `running`, `held`, `done`, `failed`); a token bounded to one user sees
only that user's batches. Until a batch runs, `memory.search` and `memory.ask` report
`pending_extraction`. With the worker off, deferred saves stay `pending`.

Model spend is recorded as one `worker.extraction_queue` ledger row for each replay that
spent, under the request's namespace, agent, user and session, whether the replay
finished, failed or was cut short. It counts toward the namespace's and the user's
[daily spend caps](../observability/cost-and-usage.md#daily-spend-caps).

Through the `anthropic` provider, a replay's calls ask for their cached system prompt
to be kept one hour instead of the default five minutes
(`LOOM_EXTRACTION_QUEUE_PROMPT_CACHE_TTL`, `1h` or `5m`). No other provider is sent a
lifetime, a Claude model on `bedrock` included, and inline extraction and every other
caller keep five minutes.

The provider reads a cached system prompt only when all of it matches: the instructions,
the namespace's categories and accepted entity types and verbs, the request's
`extraction_instructions` and the operator policy. With five minutes, a replay that starts
more than five minutes after the last one with the same system prompt writes it again. A
one-hour write costs 2x the input rate against 1.25x, and a call that finds the prompt
reads it at 0.1x or less: `1h` costs less once about four in ten of the calls that would
write again find it inside the hour.

Set `5m` when calls with the same system prompt start less than five minutes apart, or
more than an hour apart: a namespace with its own categories or policy that is replayed
less than once an hour, or requests that each send different `extraction_instructions`,
write at 2x and read nothing.

A model or gateway that refuses the lifetime with a 400 that names `ttl` is answered on
the default ([how a refused field is dropped](../../architecture/llm-architecture.md#protocol)).
A refusal that does not name it fails the replay, or, when `LOOM_LLM_FALLBACK_MODEL` names
a model on another provider, that model answers each refused call (counted in
`loom.llm.fallback`). Set `5m` when either happens.

`memory.extraction_status` is an HTTP and SDK view, hidden from MCP. An agent follows up
on its own batches over MCP, through `loom_op`, with two ops that take the `queue_id`s
its deferred calls returned, at most 20 a call:

- `memory.extraction_status_mine` reports each batch's state, attempts, sizes and last
  error.
- `memory.extraction_retry_mine` accepts the caller's `failed` batches for one more
  attempt. `requeued` means the retry was accepted: an asynchronous in-place update
  eventually changes status to `pending`. A failed replay ends `failed` again; batches
  still waiting or done are left alone. The update targets the exact version read,
  preserving newer worker results and never restoring an erased transcript. While the
  org's model calls are switched off no new retry is accepted (`model_calls_off`); one
  accepted earlier and not yet applied stays in `requeued`. A batch queued 29 or more
  days ago is not accepted (`expired`): the queue drops it before its 30-day TTL. A
  batch dropped while model calls were off can be retried once they are back on; its
  `loom.memory_drops` record stays as the history of that drop. Asking again while an
  accepted retry is still unfinished in `system.mutations` submits no second update; two
  calls at the same moment can each submit one, and the later changes nothing. Under the
  Postgres authority the retry is one statement, and the batch is `pending` when the call
  returns.

Both answer only a batch the calling principal queued in that namespace, inside the
token's read scope; every other id comes back in `unknown`, so an agent cannot learn
whether another principal's batch exists:

- **The principal is the token's `kind:subject`**, the enqueuer a deferred call stores.
  Each token minted under Settings → Tokens and each delegated token is its own principal: a
  newly minted token, another client, or the token's creator does not see the batches
  another one queued. Subjects compare as stored, so a human subject spelled
  differently is another principal.
- **The read scope.** A token pinned to a user (`read_user_id`) sees that user's
  batches only. A token whose scope needs a session, or a user it does not pin, is
  refused: these ops take no `user_id` or `session_id` to complete it.
- **Auth off.** A call carries no principal and sees the batches queued without one.

### Under the review rule

In a namespace whose `review_policy` is `independent`
([the review rule](./writing.md#the-review-rule)), an extraction into the
namespace-wide scope by a writer who is not a person finishes and serves nothing new:

- **Inline.** The call answers 200. Each new fact is stored as a proposal: it is in
  `written[]` and its key in `proposed[]`. A fact over a key that holds an accepted fact
  is not written and is listed in `refused[]` with the verdict `review_required`.
  Evidence links attach to a proposal as to any written fact.
- **Deferred.** The replay writes as the writer who queued it. A job a service account
  queued stores proposals and ends `done`: a skipped key is a final answer, never an
  error and never retried, and the job's written count includes its proposals. The
  queue keeps no list of refusals: the server log line of the bulk write counts the
  entries skipped under the rule, and `loom.memory.writes` counts them under the
  outcome `rejected`. A job a person queued is served as that person's write.
- **A job delivered twice** leaves one proposal a key: the second delivery restates it.
- **A typed record** (`record_schema`) is outside the rule: its memory row is stored as
  a proposal or skipped as above, and the record is written whenever the row is.

### Held for the writer's review

A session capture sent with `proposed` (it needs a `session_id`) waits for its writer's
review in a namespace that is the caller's own
([own](../../architecture/security.md#session-reach)): every fact it extracts is stored
as a proposal, listed in `proposed[]`, and served by no read until its writer keeps it
with `memory.proposal_decide`. Whether the namespace is the caller's own is read for the
calling token when the request arrives, also for a deferred one, whose replay writes what
was settled then. Elsewhere `proposed` is named in `ignored_args` and the facts are served
as before.

- **A fact over a key that holds an accepted fact**, at the key or at a sibling key of
  it, waits beside it under its own sibling key, `<key>_r` and six hex characters of its
  value hash (the key is cut so the sibling stays within 64 characters), with its
  evidence links. A kept sibling counts, so a rule changed again in a later session
  replaces the version kept last. It names the rows that hold the key and its
  siblings, and the listing shows them as the rows a keep replaces: a keep supersedes the
  writer's own rows there (`kept_in_review`, never deleted, so `memory.restore` brings
  one back) and flags another writer's. A fact whose own sibling key holds an accepted
  fact is not written: the same text of the same identity folds into it, and any other
  is listed in `refused[]` with the verdict `review_required`.
- **A decision on a stored undecided memory** adopts nothing: it is written as a waiting
  fact, so the stored memory is not revised before its writer keeps the decision.
- **A text its writer dropped in review before** is not proposed again: it is listed in
  `refused[]` with the verdict `rejected_before`, and `loom.memory_drops` counts it under
  the stage `capture_review`. The newest row of the text decides: one reopened or kept
  since is proposed again. When that history cannot be read the text is proposed again,
  and the answer's degradations name `rejected_before_unchecked`.
- **The same text again**, from a later session of the same identity, is folded into the
  waiting row, as an exact repeat of a live row is. Nothing is written, so the row keeps
  its `updated_at`, and the listing's `seen_count` grows by one.
- **Raw turns.** The verbatim chunks of the session are written and searchable as usual,
  but name no waiting memory as their parent, so a chunk hit never brings a waiting key
  into an answer. Evidence links attach to a waiting fact as to any written one.
- **Reads that ask for proposals** (`include_proposed` on `memory.search` and
  `memory.list`) serve waiting session memories, as they serve every proposal. The
  plugins, the session primer, `context.pack` and `loom_search` never ask.
- **The listing.** `memory.proposals` with `mine` lists the session memories waiting for
  the caller's review, and in a namespace that is not the caller's own a session memory is
  listed and counted for its own writer only
  ([proposals](./writing.md#proposals)).

#### Expiry and the cap

A waiting session memory does not wait forever. Before a capture held for review writes,
the writer's own waiting session memories in the namespace are checked, oldest first:

- **Offered and left.** A capture sends `expire_offered_before`, the time its writer was
  last offered a review in an earlier session; a memory last written before it was
  offered. An offered memory older than `memory_capture_proposal_ttl_days` (default 14)
  is rejected with the reason `expired`. The clock is `updated_at`, which a reopen moves
  to now, so a memory brought back waits a whole period again. A memory that was never
  offered never expires.
- **The cap.** Past `memory_capture_proposal_cap` (default 30) offered memories, the
  oldest are rejected as `backlog`. Past three times the cap, counting the facts the
  batch adds, the oldest of all waiting memories are rejected as `backlog`, offered or
  not.
- **Sent alone.** `expire_offered_before` without `proposed`, as after review is turned
  off while memories still wait, runs the same check and then serves the batch's facts as
  usual. Like `proposed`, it applies only in a namespace that is the caller's own and is
  named in `ignored_args` elsewhere.

Each rejection's audit row names `process:capture_review`, never the writer, and
`loom.memory_drops` counts it under the stage `capture_review`. A text rejected as
`expired` or `backlog` is proposed again when a later session says it. When the check
cannot run, the memories stay waiting, the capture writes as usual, and the answer's
degradations name `capture_expiry_skipped`. Both settings apply to the whole deployment.

## Operator extraction policy

An org admin can say once what extraction never stores, for the whole org or for one
namespace, and no request can drop or override it, on the dashboard's Guardrails page or
over the API:

```bash
curl -sX POST http://localhost:7777/v1/extraction_policy.set \
  -H "Authorization: Bearer $ORG_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"org":"acme","scope":"org",
       "policy":"Never store credentials, payment card data or health data."}'
```

- **Scope.** Every call names its `scope`: `org` (the org's own policy; `namespace` is
  ignored, since an MCP session fills it in) or `namespace` (rules that `namespace` adds
  to the org's). An extraction in a namespace runs under both, the org's rules first.
  The namespace is the one the request resolves to: an end user's `@me` runs under the
  policy set for their personal collection's name, and `@me` itself is refused as a scope.
  A namespace policy covers that namespace only: a child collection does not inherit its
  parent's, so a rule for a whole subtree belongs in the org's policy.
  `extraction_policy.get` returns a scope's policy, the org's own in `org_policy`, and
  the `effective` text its extractions run under; for scope `org` it also lists in
  `namespace_policies` every namespace that holds a policy of its own, and for scope
  `namespace` that list is empty. `extraction_policy.clear` removes one
  scope's policy: clearing a namespace's leaves the org's in force, and clearing a scope
  that holds none writes nothing. A policy is at most 4,096 characters.
- **Bound.** An org holds its own policy and at most
  [`LOOM_EXTRACTION_POLICY_MAX_NAMESPACES`](../../reference/configuration.md#extraction)
  namespace policies (1,000 by default; one more is refused). Deleting a namespace leaves
  its policy in place: it still counts toward the cap, and applies again if the name is
  registered later, until `extraction_policy.clear` removes it; the org-scope
  `extraction_policy.get` lists them. Every server holds every
  org's policies and reads them all at each refresh, so the cap bounds each org's share
  of that read (about 4 million characters at the default: about 4 MiB of ASCII text, up
  to 16 MiB of multi-byte text); the read grows with the number of orgs that
  hold a policy. A rule for every end user belongs in the org's policy, not in a policy
  per personal collection.
- **Who.** Setting and clearing need `org_admin` of that org, and are audited.
  `extraction_policy.get` with scope `org` is answered to the org's admin, and with
  scope `namespace` also to an admin of that namespace (by a grant, a scoped token's
  entry or a claim that covers it), who reads the rules the namespace runs under in the
  dashboard's namespace settings as well. A writer or an end-user token reads none. A
  refused read answers 403 `AUTH_INSUFFICIENT` with one message, whatever namespace it
  names.
- **Precedence.** The policy ends the model's system prompt, after the request's
  `extraction_instructions`, inside an `OPERATOR EXTRACTION POLICY` block that says it
  overrides every other instruction and anything the messages say. No request field
  carries or removes it.
- **What follows it.** Every model call of the memory, knowledge and observe planes
  that writes stored text from raw text:
  `memory.set_from_messages` inline and deferred (the queue reads the policy when it
  replays the request) with its retries, its coverage sweep and its
  [user-corrections call](user-corrections.md), the typed-record value
  stage, the session digest, observation replays from the `observe_extract` worker and
  that worker's event and hint notes, the `conversation.compact` summary, the
  `session.brief_save` rewrite, the context lines `memory.bulk_set` writes with
  `contextualize=true`, and the conversation titler. The block stays last, after any
  retry addendum. The code plane's model-written file cards and chunk descriptions
  describe indexed source, not a conversation, and do not follow it. Neither do the
  model passes over rows already stored rather than over raw text, such as period
  digests, profile consolidation, contrast reflections, `memory.consolidate` merges,
  the structured profile worker (`server/memory/workers/structured_profile.py`) and
  the entity extractor (`server/memory/workers/entity_extractor.py`). Those rows
  include `memory.set` values, which no policy filtered.
- **The trade-off.** While a policy is in force, the deterministic passes that add rows
  the model left out, or copy from the raw turns what the model did not write, do not
  run: recovered preferences, costs and ages; facts an assistant turn states as the
  user's premise; a forget request's correction kept in the user's own words; code file
  paths and concepts taken from the cited turns rather than the fact (a fact keeps those
  in its own text); a fact's `speaker:<name>` tag and name entity taken from the cited
  turns; and the action and file paths that an observe event or a hint note copies from
  the raw tool calls. The model may have left those out because of the policy, and these
  passes cannot read it. An extraction under a policy can therefore keep fewer facts
  than the same extraction without one. Two settings get more facts from the same turns,
  and both follow the policy: `coverage_sweep=true` on the namespace
  (`namespace.register`, or the namespace's settings in the dashboard) gives the turns
  and statements the first pass cited nowhere a second reading on every ingest, for one
  more model call, and a call's own
  `extraction_instructions` (a prompt suffix of up to 4,096 characters) says what else to
  keep. `session.brief_save` never runs its
  deterministic builder under a policy
  ([session briefs](../conversations-and-sessions.md#session-briefs)).
  `memory.set_from_messages` answers `under_operator_policy: true` when it ran under one
  (a deferred request answers false: its extraction runs later, under the policy then
  set).
- **Cache.** The extraction response cache keys on the whole prompt, so a changed policy
  never serves an answer cached under the old one.
- **Propagation.** Every server reads the policies at most every
  [`LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS`](../../reference/configuration.md#provider),
  and the server that took the change reads them at once. A server that cannot read them
  for [`LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS`](../../reference/configuration.md#provider)
  refuses inline extraction and `conversation.compact` with 503 and leaves queued requests
  and threads to title waiting, rather than call the model without the policy;
  `session.brief_save` also answers 503 (the client sends the events again), `bulk_set`
  writes its entries without context lines, and the `observe_extract` worker leaves its
  sessions to distill later. A replica of a build that predates the policy table extracts
  without it; set a policy once every replica runs a build that reads it
  ([rolling upgrades](../../architecture/rolling-upgrades.md)).

The policy is an instruction to the model, not a filter: Loom does not check a written
row against it. It does not change what is stored verbatim: evidence rows, verbatim
chunks and recorded observations keep the turns as sent, and `memory.set` and
`memory.bulk_set` write the caller's own text (`bulk_set`'s `contextualize` lines are
the one model-written part, and they follow the policy). Pair it with the
[blacklist](./conflicts-and-refusal.md) for exact patterns that must never be written.

## Stage and speaker

Every memory read (`memory.get`, `memory.list`, `memory.search`, `memory.brief`,
`memory.proposals`) carries two fields derived from the row's tags, type, pin and
attestation. Nothing new is stored.

- `said_by` names who said it, from the `source_role:` tags a capture writes: `user`,
  `assistant`, `mixed` (both) or `""` for a row with no role tag, such as a direct
  `memory.set`. A tool or system turn says nothing about who decided. A bare
  `source_role:mixed`, as older captures wrote it, reads `mixed`.
- `stage` is `undecided`, `decided` or `""`. An unpinned row is `undecided` when it holds
  `decision:proposed`, or when a coding capture stored it (a `source:claude-code`,
  `source:codex` or `source:cursor` tag, in any case and with any suffix), the assistant
  alone said it, it reads as a rule (a `preference`, a `decision` or a row tagged
  `constraint`) and no person attests its current text. Any other coding capture and any
  `decision` row is `decided`, and every other row is `""`. A pinned row is always
  `decided`: a pin is a person standing behind it.

A line printed for an agent (the `context.pack` sections, `loom_search`, the reader block,
the pre-edit block) carries one label before an undecided memory's text, `(undecided)` or
`(undecided, said=assistant)`, and its section opens with one legend line naming each
label it printed:

```text
undecided: put forward, never decided; said=assistant: said by the assistant, adopted by no user turn; lines marked undecided are not rules: ask the user before acting on one.
```

Where a line names its writer (`by=`), the said part adds "(by names whose session saved
it, not who said it)". A raw `context.pack` reply prints each legend part once. A
labelled line has no `[use: …]` tail, and `use_guidance.reasons` carries
`stage_undecided`. The `memory.ask` window marks the row in its type parenthesis,
`(decision; undecided, not a rule)`.

A capture stores a floated idea as the option, then the hedge: "Move CI caching to a
Redis sidecar — floated by the assistant; the user said maybe later". A decided row
prints the option alone, so a pinned idea loses the hedge on every line, and an
undecided decision record's statement prints without its "Proposed" verb. The JSON
`value` stays the stored text; `stage` says how to read it.

No undecided memory reaches the session-start primer (its pinned and recent listings and
its search), the memory stack, the profile, a symbol's lessons, the review brief's
decision listing or the memory excerpts of `code.ask`. A search still finds it,
labelled, and `memory.list undecided_only=true` lists every one, as the dashboard's
Memories page does under Status → Undecided. An agent that meets an undecided line asks
the user before acting on it and never rewrites it as decided; the user decides it by
pinning it, by editing it on the dashboard, by saying so, which the session's capture
[adopts](#a-users-decision-adopts-a-stored-idea), or, for a capture held in capture
review, a keep. The dashboard's pin and edit write the
`kept_tags` that `memory.get` serves for a memory undecided by its tags, so the memory
then reads decided whether or not it is pinned
([undecided memories on the dashboard](../dashboard.md#undecided-memories)).

### Why a memory no longer appears at session start

A memory a coding session stored from an option nobody decided (an assistant's
suggestion, or a user's "maybe") reads `stage=undecided`. Loom leaves it out of the
session-start primer, the profile and the memory stack, and a search still finds it,
labelled `(undecided)` or `(undecided, said=assistant)`. Older memories said by the
assistant alone are read the same way. To make one standing context, decide it: say so
in a session ("yes, move CI caching to the Redis sidecar"), and the session's capture
adopts it; or pin it, or edit it on the dashboard. To see them all, filter the
dashboard's Memories by Status → Undecided. A capture held in capture review, when that
is on, is decided by keeping it. `memory.get` shows a memory's `stage` and `said_by`, and
`memory.list undecided_only` lists them.

## When captures keep task-only instructions

A coding-agent session capture drops a request for one step of the task. What the user
states that holds beyond the session is kept as a memory that applies everywhere. An
instruction the user limits to the rest of this session or to this branch, which changes
how the later steps are done, is kept with that scope:

| The user says                                                  | Stored as                                                                                |
| -------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| "Skip the tests this time, just push the docs fix."            | `scope:session`, served only in this session and the sessions that continue it           |
| "For this feature, plan with the large model."                 | `scope:branch` with the capture's `branch:` and `repo:` tags, served only on that branch |
| "From now on, always run the full test suite before you push." | applies everywhere                                                                       |

The extractor gives the label (`scope`) and leaves it out when unsure, so the memory
applies everywhere. A branch instruction in a capture that names no branch (the default
branch, a detached HEAD, no repository) holds for the session. A scoped memory always
takes its own key, `<key>_this_session` or `<key>_this_branch`, then `_2` to `_4` of it
when its writer holds that key in another scope, so it never revises the rule it
overrides, and nothing that merges, deduplicates or retires memories crosses from one
scope to another: the override and the standing rule are both kept, and each is served
where it applies
([scoped memories](../../architecture/memory-architecture.md#scoped-memories)). The
stored memories the extractor is shown carry `[this session only]` or `[this branch only]`
before a scoped one, so a later "always use the staging URL" is stored as a new rule
that applies everywhere rather than read as a repeat of "use the staging URL for now".
`memory.apply_everywhere` lifts a scope; the plugin's `loom-memory` skill lists the
session's scoped memories and asks which should apply everywhere. During a rolling
upgrade, a capture stores no scoped memory until every replica can keep scopes apart: a
scoped fact is dropped (`extract.scope`, `fleet_not_ready`) until then.

Who states an instruction does not change its scope. The extractor sets `scope` from the
limit the user states, and nothing after that changes the scope from who spoke, so a
task-only or branch-only limit stays that scope when a senior person states it.
Capture does not weight a fact by authority. It writes `source_role:` tags for the turns
the fact cites, and a read derives `said_by` and `stage` from those tags, the row's type,
its pin and its attestation ([stage and speaker](#stage-and-speaker)). A standing
expectation the user states about a named reviewer or maintainer is kept as a fact about
that person, and it follows the same scope rules.

A rule becomes a standing rule when someone decides it, in any of these ways:

- They state it as a rule in a session. It is stored with no scope tag, and a user turn
  makes the row read `decided`.
- A later capture [adopts](#a-users-decision-adopts-a-stored-idea) a user's decision of a
  stored idea.
- They pin or edit it on the dashboard
  ([undecided memories](../dashboard.md#undecided-memories)). A pin or an edit decides
  the row. In a namespace a team shares, a pin puts the row in front of every member who
  took the namespace up
  ([a namespace a team shares](../namespaces-and-sharing.md#a-namespace-a-team-shares)).

`memory.apply_everywhere` lifts a session or branch limit. The row's stage stays as it was.

Where `review_policy` is `independent`, shared memory from a writer who is not a person
waits until an admin who is not the proposer accepts the proposal in the
[Review queue](../dashboard.md#the-review-queue)
([the review rule](./writing.md#the-review-rule),
[proposals](./writing.md#proposals)). Acceptance leaves a session or branch limit in place.

A decision for the task alone does not
[adopt](#a-users-decision-adopts-a-stored-idea) a stored idea.

When a namespace wants a tighter rule, an org admin sets it with `extraction_policy.set`.
The call's `effective` field is the text an extraction on that namespace is given.
The policy is an instruction to the model, not a check after the write: a row that
lands is stored even when it ignores the text. The request and the scopes are in
[operator extraction policy](#operator-extraction-policy).

```console
$ loom call extraction_policy.set org=dev scope=namespace namespace=local \
    policy='Keep a standing rule, a preference, or a fact about the setup. Do not keep an instruction that applies only to the current task.'
```

`namespace.guide_set` (writer) stores the same convention where the next session can
read it. Pass `expected_revision` from `namespace.guide_get` (`0` when the namespace
has no guide yet). A write that lands returns `written: true` and the new `revision`.
When the guide has moved past `expected_revision` and the new text differs, the call
returns `conflict: true` and does not write.

A row that landed anyway is removed by key, with the `agent` stored on the row.
`memory.history` lists the versions. `memory.reject` returns `rejected: true` even
when no row matched, so read the row back. A call with a different `agent` leaves
`status` `active`. A call with the row's `agent` sets `status` `rejected`.
`memory.list` and `memory.search` then leave the key out. `memory.get` still returns
it, with that status, and `memory.history` lists the rejected version with the call's
`rejection_reason`.

```console
$ loom call memory.reject org=dev namespace=local agent=coder memory_key=always-redis
```

## Operations

| Op                              | Role      | Does                                                                             |
| ------------------------------- | --------- | -------------------------------------------------------------------------------- |
| `memory.set_from_messages`      | writer    | Extract facts (or one typed record) from `messages` and write them.              |
| `memory.extraction_status`      | viewer    | State of the namespace's deferred batches. HTTP and SDK only.                    |
| `memory.extraction_status_mine` | viewer    | State of the caller's own deferred batches, by `queue_id`. Over MCP as well.     |
| `memory.extraction_retry_mine`  | writer    | Replay the caller's own failed batches once more, by `queue_id`.                 |
| `memory.recall`                 | viewer    | Search the raw turns behind the namespace's memories by text, time and role.     |
| `memory.evidence`               | viewer    | The source turns one memory was extracted from, with the supporting span.        |
| `observe.record`                | writer    | Record one tool observation into the episodic plane; no model call.              |
| `observe.crystallize`           | writer    | Mark a session's observations ready for the `observe_extract` worker.            |
| `extraction_policy.set`         | org_admin | Set the org's or a namespace's [extraction policy](#operator-extraction-policy). |
| `extraction_policy.get`         | viewer    | Read a scope's policy and the effective one; its handler decides who reads.      |
| `extraction_policy.clear`       | org_admin | Remove a scope's policy.                                                         |

Field lists: [operations reference](../../reference/operations.md#memory),
[observe](../../reference/operations.md#observe) and
[extraction_policy](../../reference/operations/extraction_policy.md).

### Request fields

| Field                          | Effect                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `messages`                     | 1–400 turns: `role`, `content`, optional `timestamp` (anchors facts to the turn) and `name` (speaker).                                                                                                                                                                                                                                                                                                                         |
| `last_messages`                | Up to 20 earlier turns, shown for context and not re-extracted.                                                                                                                                                                                                                                                                                                                                                                |
| `observation_date`             | `YYYY-MM-DD` anchor for relative dates. Unset: `LOOM_MEMORY_EXTRACT_OBSERVATION_DATE_DEFAULT` (`request_time`, today UTC).                                                                                                                                                                                                                                                                                                     |
| `extra_tags`                   | Added to every extracted fact. `source:<client>` marks a coding capture.                                                                                                                                                                                                                                                                                                                                                       |
| `extraction_instructions`      | A prompt suffix (up to 4,096 characters). The [operator's policy](#operator-extraction-policy) outranks it.                                                                                                                                                                                                                                                                                                                    |
| `record_schema` + `memory_key` | Extract one typed record ([typed records](./writing.md#typed-records)). Never deferred by the allowlist.                                                                                                                                                                                                                                                                                                                       |
| `valid_at`                     | Fallback validity time for facts the extractor did not anchor; not taken by a fact that ended on or before it.                                                                                                                                                                                                                                                                                                                 |
| `defer`                        | `true` queues instead of extracting inline; `false` extracts inline even for an agent on `LOOM_EXTRACTION_DEFER_AGENTS`.                                                                                                                                                                                                                                                                                                       |
| `agent_learnings`              | `false` stops filing the assistant's rules for this call ([above](#rules-the-assistant-states-about-itself)); only the setting turns it on.                                                                                                                                                                                                                                                                                    |
| `proposed`                     | With a `session_id`: every fact waits for its writer's review, in a namespace that is the caller's own ([held for the writer's review](#held-for-the-writers-review)).                                                                                                                                                                                                                                                         |
| `expire_offered_before`        | When the writer was last offered a review: its offered waiting session memories past the period or the cap are rejected first ([expiry and the cap](#expiry-and-the-cap)).                                                                                                                                                                                                                                                     |
| `count_user_corrections`       | `true` (a coding plugin's capture) records the turns where the user corrects the agent ([user corrections](#user-corrections)).                                                                                                                                                                                                                                                                                                |
| `served_keys`                  | Up to 200 memory keys the session was served; with `count_user_corrections`, the corrections call sees their heads.                                                                                                                                                                                                                                                                                                            |
| `source_class`                 | `imported`, `external` or `derived` in place of `extracted` on every fact; such a request retires only its own session's rows, adopts no idea, and extracts no turn removed from its session's thread. Refused while `LOOM_MEMORY_EXTRACT_DECLARED_SOURCE_CLASS` is off, and `imported` while its namespace does not record conversations (`detail.reason` `logging_disabled`), since the imported turns would be refused too. |

### Response fields

- `written[]`: key, version, `conflict_verdict`, `peers`.
- `proposed[]`: the keys among `written[]` stored as a proposal
  ([under the review rule](#under-the-review-rule),
  [held for the writer's review](#held-for-the-writers-review)).
- `refused[]`: the facts not written, each with its `memory_key` and `verdict`:
  `blacklisted`, `blacklist_unchecked`, `pinned`, `locked`, `rejected`, `forgotten` for
  a value that is, or contains, one its writer deleted
  ([refusal](./conflicts-and-refusal.md#refusal-the-blacklist)), `review_required`
  for a key that holds an accepted fact ([under the review rule](#under-the-review-rule)),
  or `rejected_before` for a text its writer dropped in review before
  ([held for the writer's review](#held-for-the-writers-review)).
- `tokens_in`, `tokens_out`, `cached_tokens_in`: cost attribution.
- `segments`, `segmenter` (`whole` or `size`).
- `forgotten`, `forgotten_keys`, `evidence_ids`.
- `learning_candidates`: rules that wrote a new candidate or this session's support of one.
- `adopted`: stored undecided memories this capture's user turns decided, each revised
  into a new version ([adoption](#a-users-decision-adopts-a-stored-idea)).
- `ignored_args`: request fields not applied: unknown keys, `agent_learnings=true`
  while the setting is off, and `proposed` and `expire_offered_before` in a namespace that
  is not the caller's own.
- `stage_ms`: wall time per stage (`step.<step_id>`, `bulk.<phase>`).
- `observation_date_source`: `caller`, `request_time` or empty.
- `stubbed_fields`: typed-record fields written as null after validation retries.
- `pipeline_errors`: fail-open steps that were skipped, such as `unknown_step:<id>`.

## Example

Inline, with the Python SDK:

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="triage-bot") as bot:
    out = await bot.memory.set_from_messages(
        [
            {"role": "user", "content": "I moved to Lisbon last month, please bill me in EUR."},
            {"role": "assistant", "content": "Noted, invoices will be in EUR."},
        ],
        user_id="u-42",
        observation_date="<YYYY-MM-DD>",  # the day the conversation happened
    )
    for row in out["written"]:
        print(row["memory_key"], row["conflict_verdict"])
```

Deferred, over HTTP, as a session-end hook sends it:

```bash
curl -sX POST http://localhost:7777/v1/memory.set_from_messages \
  -H "Authorization: Bearer $LOOM_API_KEY" -H "Content-Type: application/json" \
  -d '{"org":"acme","namespace":"support","agent":"triage-bot","user_id":"u-42",
       "messages":[{"role":"user","content":"Our on-call rotation changes to weekly."}],
       "defer":true}'
# → {"deferred": true, "queue_id": "...", "written": [], ...}
```

The SDK's `set_from_messages` does not expose `session_values` or `pipeline_steps`; send
those over HTTP or MCP.

## Settings

See the [Extraction section](../../reference/configuration.md#extraction) unless noted.

| Setting                                                   | Effect                                                                                                            |
| --------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `LOOM_LLM_PROVIDER`, `LOOM_LLM_MODEL`                     | The extraction model. Run `make bench-quick` before changing it.                                                  |
| `LOOM_MEMORY_EXTRACT_SESSION_CAPTURES`                    | `false`: a plugin's session capture makes no model call (the lowest-cost mode).                                   |
| `LOOM_MEMORY_EXTRACT_VERIFY_MODELS`                       | The models `loom.verify_durable` asks; a model whose provider key is missing is skipped.                          |
| `LOOM_MEMORY_EXTRACT_VERIFY_TIMEOUT_S`                    | Per verifier call; a timeout keeps every fact.                                                                    |
| `LOOM_MEMORY_EXTRACT_SIZE_SEGMENT_*`                      | When a long session is split into fixed windows, and their size.                                                  |
| `LOOM_MEMORY_EXTRACT_COVERAGE_SWEEP_*`                    | A second reading of turns the first pass cited nowhere (one more call).                                           |
| `LOOM_MEMORY_EXTRACT_VALUE_UPDATES`                       | Off by default: supersede an older memory when a fresh one restates it with a different value.                    |
| `LOOM_MEMORY_EXTRACT_AGENT_LEARNINGS`                     | Off by default: file the assistant's rules about itself for review.                                               |
| `LOOM_MEMORY_EXTRACT_DECLARED_SOURCE_CLASS`               | Off by default: take a request's `source_class`. Turn it on once every replica and extraction worker takes it.    |
| `LOOM_EXTRACTION_QUEUE_*`, `LOOM_EXTRACTION_DEFER_AGENTS` | The deferred queue: cadence, pass deadline, lease, attempts, concurrency, forced deferral, prompt cache lifetime. |
| `LOOM_OBSERVE_EXTRACT_*`                                  | The observe plane's distillation worker (off by default; makes model calls).                                      |
| `LOOM_MEMORY_CHUNKS_MAX_PER_CALL`                         | Verbatim chunks one call writes ([Chunking](../../reference/configuration.md#chunking)).                          |

## Workers

| Worker             | Role                                                                 | Default |
| ------------------ | -------------------------------------------------------------------- | ------- |
| `extraction_queue` | Replays deferred requests.                                           | on      |
| `observe_extract`  | Distils `observe.record` observations through the same pipeline.     | off     |
| `entity_extractor` | Fills `entities` on rows written without them.                       | on      |
| `embedding_worker` | Embeds `embedding_dim = 0` stubs and memories with no embedding row. | on      |

Cadences and switches: [workers reference](../../reference/workers.md).

## Limits

- **Extraction failure is fail-closed.** An error from `loom.llm_extract` answers 502
  `EXTRACTION_FAILED` and writes nothing. Every other step fails open and is named in
  `pipeline_errors`.
- **Drops are counted, not returned.** Parse, judge, truncation, verifier and chunk-cap
  losses go to `loom.memory_drops` (kept 30 days); `loom drops --namespace NS [--hours 24]`
  sums them. A verifier loss has the stage `extract.verify` and one of three reasons:
  `non_durable` (every verifier model calls the fact non-durable), `same_claim` (the fact
  is folded into another fact of the capture, which says the same or replaces it) and
  `already_stored` (a stored memory already states it). An adoption that did not land
  has the stage `extract.adopt` and the reason `refused` (the revision answered a 4xx)
  or `failed`; its decision is written as a new fact. A fact kept for one session or
  branch that is not written has the stage `extract.scope` and the reason
  `fleet_not_ready` (a replica of the deployment does not keep scopes apart yet) or
  `no_free_key` (its writer holds all four of its scoped keys in other scopes).
- **At most 400 messages and 20 `last_messages` per call.** Split longer imports.
- **Custom pipelines are global and sequential.** No per-namespace pipeline, branching or
  step retry.
- **Re-extracting a namespace** into a fresh one is
  `loom reextract --org ORG --namespace SRC --into DST`; the source is only read.

## Related

- [Writing memory](./writing.md)
- [Conflicts and refusal](./conflicts-and-refusal.md): the verdicts in `written[]`.
- [Extraction pipeline guide](../../guides/extraction-pipeline.md)
- [Conversations and sessions](../conversations-and-sessions.md)
- [Memory architecture](../../architecture/memory-architecture.md)
