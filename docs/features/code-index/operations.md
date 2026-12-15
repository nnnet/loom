# Code operations

This page maps questions to `code.*` ops. Every argument and output is in the
generated [operations reference](../../reference/operations.md#code), and in each op's
MCP description.

## Calling a code op

All read ops take `org` / `namespace`. When a call omits them, the MCP transport uses
the `X-Loom-Code-Scope: <org>/<namespace>` header the coding-agent plugins send for the
current checkout, and otherwise the deployment's default code namespace
(`LOOM_CODE_ORG` / `LOOM_CODE_NAMESPACE`). Explicit arguments win, and authorization
runs on the named namespace either way: a header naming a namespace the token cannot
read is refused, never widened. With no default set, a call that names no namespace is
refused with a validation error, or with `IDENTITY_INCOMPLETE` for a namespace-scoped
token. Either refusal names the code namespaces the caller can read in the org the call
acts in, the ones `code.repos` lists to it as readable: up to 20, sorted, in the message
and in `detail.namespaces` (`namespaces` in an MCP result). A caller that reads none gets
an empty list and is pointed to `code.repos`. The names are read within a rate limit of
the caller's own: each lookup draws the `code` buckets on a slot per token subject, and
the org's. Past it, or when the listing cannot be read, the refusal points to
`code.repos` and carries no `namespaces`: a missing list means the names were not read,
an empty one that the caller reads none.

Over MCP, a `namespace` that is no namespace runs on the one it names: a repository's
name, or an indexed namespace's name with a longer or shorter commit hash, when the
caller can read exactly one match. The result says so in `namespace_resolved`
([MCP reference](../../reference/mcp.md#sessions-and-identity)).

On every surface, a code call's `namespace` may name a branch as
`<repository or namespace>@<branch>` (`ClickHouse/ClickHouse@26.4`). It runs on the
namespace that indexes that branch of the repository, and authorization runs on that
namespace as on any other. A branch the repository does not index, or the caller cannot
read, answers `UNKNOWN_BRANCH` and lists the branches the caller can read.

Several ops also take `namespaces=[…]` (up to 8) to ask across branch indexes at once.
`code.search`, and `code.grep` and `code.symbol` in presence mode, also take `repo_group`
to ask across every repository of a [repository group](repository-groups.md) (up to 16).
Every answer that returns results carries a `trace_run_id`; report what you did with the
hits through `code.outcome` so ranking learns from it.

The same call in each surface:

```bash
# HTTP
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.search" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-myrepo","query":"where are request quotas enforced?","top_k":5}'
```

MCP, the `loom_code_search` tool:

```json
{
  "query": "where are request quotas enforced?",
  "namespace": "code-myrepo",
  "top_k": 5
}
```

```python
# Python SDK
from loom import Agent

async with Agent("acme", "support", "review-bot") as agent:
    # agent.code.* sends no namespace: the server's default code namespace answers
    hits = await agent.code.search("where are request quotas enforced?")
    # any code namespace, through the generic call (fields win over the Agent's identity)
    hits = await agent.call(
        "code.search", namespace="code-myrepo", query="where are request quotas enforced?"
    )
    for u in hits["results"]:
        print(u["path"], u["start_line"], u["symbol"], u["tier"])
    await agent.code.outcome(hits["trace_run_id"], "used_in_answer")
```

**MCP listing.** The `coding` toolset lists `code.search`, `grep`, `enclosing`, `ask`,
`symbol`, `outline`, `callers`, `context_pack`, `impact`, `pr_check` and
`bisect_candidates`. `core` lists the first eight only with `LOOM_MCP_CODE_TOOLS=true`
(default off); `tracker` lists `impact`, `pr_check` and `bisect_candidates`. Every other
code op is callable by name or through `loom_op`:
`loom_op {"op": "code.index_status", "arguments": {"namespace": "code-myrepo"}}`. These
are served over HTTP and the SDKs only: `code.outcome`, `code.changed_paths`,
`code.hook_events`, `code.agent_use`, `code.agent_sessions`, `code.session_timeline`,
`code.refresh`,
`code.reindex`, `code.calibrate`, `code.context_packs`, `code.coverage.watch`,
`code.coverage.unwatch`, `code.scip_ingest`, `code.scip_status`;
`LOOM_MCP_CODE_UPLOAD_TOOLS=true` serves the last two over MCP as well. An op's MCP tool name is `loom_` plus its name with dots as underscores. Toolsets:
[MCP reference](../../reference/mcp.md#toolsets).

**CLI.** There is no client CLI for the search and read ops; `loom agent-use` prints the
adoption report ([agent-use.md](agent-use.md#compare-repositories-from-the-terminal)).
`loom code …` (`init`, `backfill`,
`reconcile`, `compact`, `reembed`, `backfill-prs`, `scip-full`, `scip-delta`, `warm`,
`describe`, `stats`, …) is the server's admin CLI
([CLI reference](../../reference/cli.md),
[code index operations](../../operations/code-index-operations.md)).

## Find

| Op                        | Use it when                                                                                                                                                                                                         |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.grep`               | you hold an exact string. Literal by default, `regex=true` for RE2; `mode` = `matches`, `files`, `presence` (across `namespaces` or a `repo_group`) or `message` (a printed message → the statement that prints it) |
| `code.symbol`             | you hold a name: definitions with signature and span; `uses=true` adds every line that mentions it, `near_paths` ranks several definitions by the files you are in                                                  |
| `code.search`             | you have a question in words. Hybrid symbol + lexical + vector retrieval; put an identifier you hold in `pattern=`                                                                                                  |
| `code.ask`                | you want a synthesized answer with citations (served from the shared answer cache while the entry is valid; see [`code.ask`](../../reference/operations/code.md#codeask))                                           |
| `code.files`              | you want files by name, glob or basename stem                                                                                                                                                                       |
| `code.enclosing`          | you have `path:line` locations (up to 200) and want the enclosing function of each                                                                                                                                  |
| `code.outline`            | you would otherwise read a whole file to see what is in it                                                                                                                                                          |
| `code.read` with `prefix` | you want a directory read whole within a token budget, or sized first with `count_only=true`                                                                                                                        |
| `code.map`                | you want an orientation map of the repository's modules                                                                                                                                                             |
| `code.trace`              | you have a stack trace: each frame resolved to its unit                                                                                                                                                             |

`code.symbol` and `code.grep` start their answer with a `lead` block: what a
text search cannot answer about the definition they found. It covers one
definition: the first function, method, class or type definition outside test
files and documents (variables, fields, macros and document sections are
skipped). For `code.symbol` it is the first such definition the name resolves
to, and the block is left out when the answer does not serve that definition
(`min_fan_in`, `token_budget`). For `code.grep` it is the first such enclosing
definition of a first page's bodies whose name the pattern holds as a whole
identifier, else the first such one. Its entry carries `symbol`, `path` and
`line` and three answers:

- `callers`, from [`code.callers`](../../reference/operations/code.md#codecallers)
  one hop: `count`, `files`, `through_overrides` (callers reached through a base
  or an override), `dispatch` seeds, the first three call sites, `truncated` and
  `epistemic`.
- `tested`, from
  [`code.coverage_claim`](../../reference/operations/code.md#codecoverage_claim):
  `verdict`, `tests`, `strongest_tier`, `measured` (`executed` or `unexecuted` by
  a verified coverage run) and the first three test files.
- `changed_by`, from
  [`code.symbol_history`](../../reference/operations/code.md#codesymbol_history):
  `prs`, `level` (`function` when the tracker read the diffs, `file` otherwise),
  `fixes`, `reverts` and the first three PRs, those naming the definition first.

`at_commit` takes a commit, such as the merge commit of a reviewed PR, and the block
answers as of it, so a replay does not see what merged later. The index keeps only the
indexed head's rows, so each answer keeps the head's rows the commit held:

- `changed_by` keeps the PRs whose merge commit the commit contains; a PR with no merge
  commit recorded, or one the mirror lacks, is left out. It reads the newest 120 PRs of
  the file, as at the head; when the window is full and holds a PR the commit does not
  contain, `truncated: true` says the commit's own may be past it.
- `tested` and `callers` keep the tests and call sites whose files the commit holds, and
  a kept row whose file differs between the commit and the head carries
  `changed_since_at: true`. `tested` reads up to 100 tests, and `truncated: true` says
  `tests` also counts ones past those, never checked. Its `verdict` and `strongest_tier`
  are those `code.coverage_claim` gives the tests it keeps, with the head's coverage run
  read as not current (so it never makes the definition unexecuted, and with a run a
  `weak_evidence` or `uncovered` verdict reads `unknown`) and a control a test proved
  holding only while the commit holds such a test; `unknown` when it keeps none of the
  tests it read. It leaves `measured` out.
- Each answer counts what it left out in `dropped`, and the entry carries
  `at_commit: {sha, head}`.

The rows are the head's: a test or call site added after the commit to a file it
already held still counts, and so do a kept test's tier from the head's coverage run
(`executed`) and a `pr_cooccurrence` tier a later PR earned. `code.test_gate` instead
counts only a run the commit contains.

The commit is resolved as for [`code.test_gate`](#find-the-tests-a-change-obliges), with
the same refusals: a commit the mirror cannot place inside the indexed head is a 422,
and a mirror not ready yet a 503. The indexed head's full sha checks nothing and reads
no mirror. With no definition to lead with, the commit is not read. Placing the commit
runs under the block's wall (and `code.grep`'s `deadline_ms`): a call that leaves it no
time serves no block and notes `lead_at_commit_deadline` in `degraded`. `at_commit` is
read only with `lead`. A server older than the field ignores it and names it in
`ignored_args`, so a replay checks that the entry carries `at_commit`.

The three answers run at once: in `code.symbol` beside the op's own reads, in
`code.grep` once the page's reads are done. Each passes the
[history policy](../tasks-and-decisions.md#history-policies) gate its op has.
The answers write no `agent_events` row of their own, so a rule leaf that reads
past events (`formerly`, `count_within`, `not_since`) on `code.callers`,
`code.coverage_claim` or `code.symbol_history` does not count them: a rule meant
to count the reads a `lead` block makes names `code.symbol` or `code.grep`.

The answers share what the latency budget of the call's shape leaves after the
time already spent, less a reserve for the rest of the answer, and at most what
`deadline_ms` leaves. In a `code.grep` that reads lessons the reserve is the
lessons read's own bound (`LOOM_CODE_ENRICH_TIMEOUT_S`, 0.5 s): the answers leave
it its whole bound; it still ends where the `lead` budget does. A value near that
budget leaves the answers no time, and such a call serves no block. The shape is
`lead`, 600 ms for `code.symbol` and 1000 ms for `code.grep`; a `code.symbol`
lookup ranked by `near_paths` or `pr_number` keeps its `ranked` budget (3000 ms) and one that
reads the uses brief its `uses_brief` budget (1500 ms). These budgets are not
measured in production. Raise them with a multiplier in
`LOOM_LATENCY_BUDGET_OVERRIDES`: `{"code.symbol": "2x"}` scales every shape. A
tracker statement of `changed_by` can keep running on the tracker's server after
the wall; the answer does not wait for it.
The answers' ClickHouse statements hold a bounded number of the pool's slots
(`LOOM_CH_POOL_MAXSIZE`) and never wait for a pool slot:
[statement classes](../../architecture/clickhouse.md#statement-classes-deadlines-and-traffic-classes)
gives that number, each call's width and the work that runs outside it. An answer that does
not come back reads `{"unread": why}`, and the rest of the response is served:

- `deadline`: still running when the budget ran out.
- `busy`: other calls held the block's pool slots, or the pool had no slot free at once.
- `failed`: the op raised.
- `policy`: a history policy rule denies the op.
- `ambiguous`: the op refused an ambiguous name.
- `unresolved`: the op did not resolve the definition.

The response's [`degraded`](../../reference/http-api.md#degraded-answers) names
each answer that read `busy` or `failed`, as
`code.symbol: lead_tested_unread (busy)`; a `failed` one names the error the op
raised. The other kinds are not listed: each is a limit working, not a fallback.

The uses brief and the definitions are fitted to `token_budget` first; a block that does not
fit what they leave is withheld whole. When less than 0.1 s is left for the answers, none
starts and the block is left out, so the call keeps the budget it has without the block. A
block whose answers all came back as `busy`, `policy` or `unresolved` before any of them
held one of the block's pool slots is served, and its call keeps that budget too.
`lead: false` leaves the block out. `code.edit_context` has no `lead` block; it reads the
definition's tests itself.

Pass `pattern` as a list of exact strings to find any of them in one scan. For
example, `["parse(", "parse_async("]` matches both fragments without escaping
the parentheses. All alternatives share a result limit, and each matching line
or file appears once.
`mode: "message"` and `regex: true` require a single string.

To find implementation and existing tests together, batch code text and test
name prefixes and omit `path_prefix`. To restrict the search, add
`path_globs` that cover both roots.

Use `code.edit_context` for implementation, indexed tests and linked notes in
one request. Give the definition name or location if known. Literal `clues`
can locate the edit target in the named file or across the index when you omit
`name`. A repository lookup returns source when its verified matches identify
one file. Competing files return candidate locations. A missing call
expression can recover source from its qualified argument. It reports
`resolved_by: file_argument` for a named file or `repository_argument` for a
repository lookup. When several test calls are close together, Loom prefers
examples from different source windows when it can verify their excerpts.
When direct examples are absent, edit context can show tests that reach the
definition through one indexed caller. Such examples carry `evidence:
indirect_call` and a `via` source location. Loom ranks at most 50 candidate call
sites; those in a test module named after the definition's Python module
(`test_app.py` or a `tests/app/` directory for `app.py`) are read first, so a
definition with more test call sites than that keeps its own module's tests among
the candidates.

A definition with no test call site to show carries `tests` and
`test_link_state` in place of `examples`. `tests` holds the first three test
files [`code.test_gate`](#find-the-tests-a-change-obliges) lists for an edit of
that definition, each with its `why`; there is no `tests` when the gate names
none of the definition's leads. `test_link_state` is `executed` or
`unexecuted` when a verified coverage run measured the definition, else
`linked` when a call chain links a test to it and `unlinked` when none does.
`unlinked` is not proof that no test runs it.

A name that resolves to one declaration also carries the calls around it, so a
signature change and the body's contracts need no `code.callers` or
`code.symbol` call. `callers` is the compact block `uses_brief` gives
`code.symbol` (`count`, `files`, at most eight `top` sites, `truncated`,
`epistemic`) without the call sites in test paths, which `examples` serves. A
hub, with more production call sites than one read takes, answers `{count_floor,
skipped: "hub", epistemic}` instead, its floor counting the production sites
read; `code.callers` lists them. `callees` lists at most eight functions the
repository defines that the body calls, in call order, each with its `name`,
`signature` and the call site's `path` and `line`; `callees_truncated` says the
read stopped among the body's own callees. `false` does not prove the list
complete: when the compiler-resolved calls alone fill the read, callees only the
parser resolved are not read. A recursive call is listed in `callers`, as a call
site into the definition, and left out of `callees`. A type carries neither: the
lines that name it are a grep of the whole index, which `code.symbol` lists for
one type. An overload, a name with several definitions and several members a
file clue matched carry neither. Both are read beside the body within one
`LOOM_CODE_ENRICH_TIMEOUT_S` bound and counted in `tokens_returned`; a block
whose read fails or runs past the bound is left out and named in `degraded`, and
a callee has `signature: ""` when the index holds no readable signature for it
or the signature read failed or ran past the bound, which is also named in
`degraded`.

`at_commit` reads the `path:line` and `path:symbol` names of `code.edit_context`
at an older commit, such as a merged PR's merge commit, and answers them at the
indexed head. A file renamed since is read at its new path, and a line moves by
the lines the changes above it added and removed. A line the head rewrote lands
in what replaced it, and a line it removed on the line kept before the removal.
The response's `at_commit` block lists each name the head reads elsewhere or whose
line it rewrote or removed, with `at_head` and `line_changed_since_at` (about the
line: the head rewrote or removed it). `at_head` is empty for a file the head no
longer holds, or holds as a submodule or with its type changed between regular file
and symlink, and that name is answered not found. A path that is a submodule at the
commit holds no file there and is refused. In a range with more added and removed
files than git's rename limit pairs, git finds only renames without edits, so a file
renamed and edited there reads as removed. Below the head a name gives the file's
full repository path, and a `path:symbol` is looked up at that path, never by its
suffix: a name the commit holds no file at is refused. `at_commit` with `clues`,
which are text of the indexed head, is refused too.

`diff` takes a unified diff in place of `names`. Each run of changed lines becomes a
`path:line` name on the diff's old side, with the file's old path: the first line the run
removes or rewrites, or the line that added lines follow (line 1 at the top of the file),
and a name on a decorator whose `@` line the hunk shows, that line or a line of its call,
moves down past the decorators the hunk shows to the definition they decorate. The old side
is the revision the index holds, as for a working tree's diff, or `at_commit`, such as a
merged PR's merge base. The names are answered in one call, as one batch of `names`,
under two bounds: `LOOM_CODE_EDIT_CONTEXT_DIFF_READS` (64, live; "the bound" below) and
the 256 names a response lists.

- Taken: every run of the first files the diff names, up to the bound. The call reads
  each such file's definitions once and, under `at_commit`, runs one git diff per file,
  whatever the file's run count.
- Read: the first definitions the runs taken reach, up to the bound, each answered once
  in `edit_targets` by its first changed line, which stands for all of its runs wherever
  they fall in the diff. A run in a nested function, such as a lambda, reads it with the
  function around it, a read apart from that function's own. Under `at_commit`, a file
  the head no longer holds is answered once too, `not_found`, by its first run; only the
  runs the answer reads or lists keep an `at_commit.names` entry. The definitions carry
  head spans, so under `at_commit` a run that stands for later runs has an entry whose
  `last` is the last of them, which places them without another read.
- Answered without a read: the first runs taken in no definition, up to the bound, such
  as an include or a top-level registration. Each is `not_found` with the definitions
  near its line as `candidates`, as a `names` item is, from the read of its file.
- Listed: `names_not_read` holds, in the diff's order, one name for each definition past
  the bound (its first changed line, which stands for all of its runs) and each run of a
  file past the ones taken, at most 256 names. Send them as `names`, eight per call,
  with the same `at_commit` and `token_budget`. `names_not_listed` counts the names past
  them and the runs taken in no definition past the bound, which a `names` item would
  only answer with candidates. A file past the ones taken is listed run by run, since the
  call reads none of its definitions to group them; its runs cost fewer calls sent as
  another `diff` of those files' hunks, which takes up to the bound of files and reads
  each definition once.
- Cut to `token_budget`: a positive `token_budget` caps the estimated tokens of the
  definitions and candidates answered, in the diff's order, a definition two reads return
  counted once. The first read is answered whatever its size, so a name sent back always
  gets an answer. The answer ends at the first read after it that does not fit, and the
  reads past it are listed in `names_not_read` with the others. Caller lessons and read
  sources are not counted (`include_related_source: false` leaves the read sources out),
  and every read up to the bound still runs. A `names` batch takes `token_budget` the
  same way; with `name` or `clues` it is refused. A name past the cut that shares a kept
  name's read and has no candidates is answered with that read's definitions; the other
  names past the cut are listed in `names_not_read`.

The batch reads at most eight names, files, git diffs and caller lessons at a time; the
caller lessons share `LOOM_CODE_ENRICH_TIMEOUT_S` counted from the start of the batch's
reads, so a batch that reads longer than that serves none. Its read sources are read in
rounds of eight targets that bring new definitions, one round after another, each with the
caps and bound one call of eight names has. A batch of more than eight names is priced by
its `diff_batch` budget (19,200 ms), one of eight or fewer by `named_batch`. As in a batch
of `names`, a name whose read fails (a git diff under `at_commit` that times out, a file
it refuses) fails the whole call.

A file the diff adds, copies or deletes names no line, and neither does a file the index
reads no definitions from, such as docs or plain config (by the language the index
recorded for the file, or by its path alone for a file it does not hold or whose last
ingest failed), or a path that a `path:line` name cannot spell, such as `Makefile`, so the
reads go to source files. `diff` with `name`, `names` or `clues` is refused, and so is a
diff that names no line.

A batch of `names` can place a bare name that several files define. The files
that place it hold the definitions of the batch's other names that spell a path
(`path:symbol` or `path:line`) or have one definition. A name that resolves to
no definition contributes no file, and neither does another bare name with
several definitions. When one of the name's definitions shares a file or a
directory with those files, only that definition returns its source. Its entry
in `edit_targets` carries `picked_by` (`same_file` or `same_dir`) and lists at
most ten of the other definitions under `candidates`, each with its path,
qualified name and start line. Ask for another one as `path:line`. The entry's
`status` is `resolved`, or `ambiguous` when the placed definition has
overloads. While a source file defines the name, a definition in a test,
example, benchmark or vendored path, in a stub file or in a generated file such
as a mock is not placed, and it does not keep a source definition beside it
from being placed. A batch whose other names place nothing, and a call with one
`name`, return every definition.

When an exact call expression such as `convert(row.value)` is absent,
`related_on_miss: true` looks for its qualified argument in the same scope.
The `related` block names the argument and carries its verified lines and any
excerpts or bodies. It includes six lines of surrounding source when full
bodies are disabled and `context_lines` is omitted. Set `context_lines: 0` for
matching lines only. `matches` stays empty. Linked notes can accompany the
related hits and their resolved dependency definitions. Coding MCP
connections enable recovery by default. HTTP and SDK
callers can opt in.

A literal batch can recover one missing call alongside other exact literals,
such as an existing test name. The exact matches and related source stay in
their respective result fields.

In matches mode, a literal can end with `\n` or `\r\n` to match that physical
line ending. The check uses file metadata from the same indexed revision.
Notebook projections and reference excerpts support literal text matches.
The returned match text excludes the terminator.

Use a list for literal alternatives. When a string of call fragments separated
by pipes fails to compile as a regex, `related_on_miss` can find qualified uses
of one shared member spelling in the same search scope. The `related` block
gives the source lines and identifies the member spelling. Resolved dependency
bodies require a verified qualified argument.

A literal call prefix such as `convert(row.value` can also show where
`row.value` appears in other scopes. Coding MCP connections enable this
with `related_on_prefix`. The exact hit list and its pagination stay separate
from related source. A batch with one qualified argument can return its other
uses even when other literals fill the exact page. Use `context_lines` to
choose the excerpt radius. It defaults to six lines for related excerpts. HTTP
and SDK callers can opt in. A failed or incomplete related scan sets `partial`
and keeps the exact matches.

Coding MCP connections can include a resolved Python argument definition and
its direct helper under `related.dependencies`. The index must bind the same
argument to one target, and the retained bodies must share the hit's revision
and satisfy the request's path filters. HTTP and SDK callers can set
`include_dependencies: true` with `related_on_miss` or `related_on_prefix`.
Set `include_dependencies: false` or `context_lines: 0` to omit these definitions.
A literal batch can include the same definitions when its call expressions
refer to one argument and the exact matches contain its use.
When a literal names a Python function whose body forwards to a single call,
`include_dependencies` can also return the bound target under
`related.dependencies`. The related pattern names the forwarding function.
This case requires enclosing bodies. The target must share the match's indexed
revision and satisfy the path filters.

In matches mode, `code.grep` returns the enclosing definitions beside the hit
lines by default. Pass `include_body=false` to omit bodies and `context_lines=0`
for matching lines only.
Each definition appears once. Its `lines` lists the matching
locations. The same retained-source reader backs `code.enclosing`, including type
and document-section fallback. The Python index keeps decorators in their
owning function's source chunk, so a hit inside a decorator can return the
complete definition. No token budget is imposed on these grep bodies.

`code.grep(context_lines=3)` adds up to three source lines on either side of
each match in `contexts`. Each window gives its path, inclusive source line
range and exact text at the match's indexed revision. Overlapping lines in the
served page appear once. Around exact matches, Loom fills gaps in retained
source from the verified Git blob for that revision when available. Lines
within the requested window that cannot be verified set
`contexts_partial=true`. The option is available in matches mode.

With `include_body=false`, the windows also show where each match sits. For
every Python definition holding a match, they cover its decorators, signature
and docstring, so the contract of that code is in the excerpt. A docstring
longer than 12 lines keeps its first 9 and last 3 lines. The window before a
gap of three or more lines carries `docstring_elided` with the `start_line`
and `end_line` left out; a shorter gap is shown. `end_line` is absent when the
docstring's end was not read. A page adds at most 48 such lines beyond its
match windows, in match order; a definition that does not fit keeps only its
match windows. Definitions in other languages keep their match windows.

Header lines come from the indexed source the search read. Lines it does not
hold are read from the verified Git blob after the match windows, for the
definitions the page's 48 lines can still show. With `deadline_ms`, no file is
read for a header alone. A header that cannot be verified is not shown and
does not set `contexts_partial`. Definitions that share a name, such as a
property's getter and setter, can share one indexed range: a header is shown
only when the lines read place the match inside the definition they start.

Over MCP, an excerpt reply names the full ranges to read with
`loom_code_read` in `next`. When a listed definition's first line or part of
its docstring is not shown, `next` says so and asks for the full read before
an edit.

The default returns matching lines. Bodies are read only for the served page
and must contain the matching line at its retained revision. Page reruns remove
definitions belonging to earlier pages. If source cannot be verified,
matching lines remain available with `definitions_partial=true` and a
`definitions_note`. Unresolved or elided definitions retain their structural
disclosures and next lookup when available. Check those fields before treating a
missing body as missing code. The flag is rejected outside matches mode.

For MCP replies, a nested definition can carry `body_in_symbol_id` when its
exact source lines are already present in an enclosing body on the same page
and the reference makes the reply smaller. Its value is the enclosing
definition's `symbol_id`. Use the nested definition's own line range to read
its source within that body. `explain=true` returns each body separately.

`code.read` reads exact indexed source lines in one file or across a batch of
`ranges`. The reply includes lessons with verified links overlapping those
windows at the returned revision. File-wide lessons, decisions, constraints
and pins remain eligible. A retained decision, constraint or pin with an
unverified link is marked `unresolved`. Set `include_lessons=false`
when the session already has the relevant notes.

With `prefix`, `code.read` returns `bundle`: every indexed file under that path prefix
(`""` or `.` is the whole repository) as one reply within `token_budget` estimated tokens.
It reads `prefix` as `code.diagram` does: a backslash as `/`, leading `./` and `/` dropped.
When the scope fits, every file is `full`, its whole text. Otherwise each kept file is
an `outline`, one `<start>-<end> <kind> <name><signature>` line per declaration,
followed by the bodies of its most-called functions, each after a
`--- body <start>-<end> <name> (fan-in <n>)` line. Fan-in is the number of live call
sites the index records for the function. A file whose whole text costs no more than its
outline and bodies is sent whole, and so is a file without an outline (Markdown,
configuration, an empty `__init__.py`) while it fits the room left, smallest first.
Files that do not fit are listed in `left_out` with their estimated tokens, and
`left_out_count` counts all of them. Each block carries its
indexed `blob`, and `local_note` says that files that differ locally from `as_of` must
be read locally. The summary line says what was left out and names the next calls: a
`code.read` of the first outlined or left-out file by path that a range read serves (one
with indexed chunks, whose source the server holds), and the `prefix` of the child
directory with the most tokens left out for the budget. A bundle reads only as many
declaration rows as its budget could carry outline lines, those of hand-written files
first and those of generated files from the rows left, each in path order; when a scope
has more, the summary names the file the rows stop at, and the files read after it have
no outline: every later file, or, when the rows stop in a generated file, the generated
files after it.

The default budget is 16,000 tokens; HTTP takes up to 64,000. Over MCP the budget is
capped at 20,000 and filled to 85 %, never past 12,000, so the reply stays under the
48,000 characters past which an MCP client may save a result to a file; the summary says
when a request was clamped. Estimates use characters per token by file kind, measured
against o200k_base, and `tokenizer` says that other tokenizers count differently.

`count_only=true` returns `counts` instead: the scope's estimated tokens in total and
per child directory, most first (up to 200), and `fits`, whether every file whole fits
the effective budget (`token_budget` × 0.85 over MCP, at most 12,000) by its size
estimate. A bundle reads every indexed file whole, an empty one included, except a
notebook, a generated file the index declares without its text, a file larger than
`code_ingest_max_file_bytes` or 8 MB (whichever is smaller), and a row without a blob
id: each of those comes back as its outline when it has declarations, else is left out
as `unreadable`; while the scope holds any of them, `fits` is false. A bundle then
reads each file whole when the server holds its source, though a file whose JSON-escaped
text runs longer than the estimate (tabs, quotes, non-ASCII) can still come back as an
outline, the least-called file first, with its most-called bodies. A budget without room
for a bundle's own fields (its summary at its longest for the scope's file count and
longest path, `as_of`, room for left-out rows) is refused with a 422 that names the
least and the largest `token_budget` with room for them, or, when no budget of the
transport has room, says to read a narrower prefix; `fits` is false at any budget the
bundle refuses. A scope of more than 2,000 files answers with
its counts and an empty bundle (and `fits` false): read a child directory. Vendored and
excluded paths are never indexed, so no bundle holds them; a generated file, whose
declarations the index holds without its text, comes back as its outline, never with
bodies or whole, and over budget only when the other files leave room for it.
Expected-output fixtures are counted in the summary and left out. A bundle carries no
lessons. On a server without a mirror of the repository, a bundle holds outlines only
and says so.

A caller with a clock of its own passes `deadline_ms` to `code.grep` or `code.search`
(clamped to 200–60000; 0 means none, and unset takes `LOOM_CODE_SEARCH_DEADLINE_MS`):
the request stops starting new work when the budget runs out and returns what it has,
`partial: true` with a `partial_reason` naming what did not finish (a grep scan stopped
by ClickHouse's break-on-timeout, a search leg, rerank, HyDE), instead of timing out.

A failed lexical or vector retrieval leg also returns `partial: true`. Its
`partial_reason` names the unavailable leg, and `note` warns that results are
incomplete. These warnings survive the default MCP result shaping and searches
across repositories. An empty result during an outage does not prove that no match
exists. Failed-leg results are neither memoized nor saved as continuation pools;
retry after restoring the provider or store. Choosing `legs: "lexical"` deliberately
is not a failure.

Providers that record request outcomes expose failures in `/v1/health` under
`providers_degraded` and `problems`, and in the dashboard's Health view. A successful
recorded call clears its warning. Other providers and constructor failures can
produce a search warning without a health warning. Check credentials, permissions
and quota. Health reads make no provider calls and cannot detect expired credentials
before a real request encounters them.

In `mode: "message"`, a pattern that matches no statement template (a code line rather
than a rendered message) is grepped once more as a literal and the answer says
`fallback: "literal"`.

**Examples.**

```bash
# Which release branches contain this string? One call, one row per namespace.
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.grep" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","pattern":"retry budget exhausted","mode":"presence","namespaces":["code-myrepo","code-myrepo-2-4"]}'
```

```python
d = await agent.code.symbol("QuotaLimiter::check", uses_brief=True, include_body=True)
located = await agent.code.enclosing(["src/quota/limiter.py:88", "src/api/routes.py:140"])
```

Set `example_context_lines` on `code.symbol` to return retained source around each
usage example alongside the definition. Where the source is available, the
example's `context` contains `commit`, `start_line`, `end_line` and `text`.
Source must match the indexed revision of the usage site. An explicit token
budget reserves room for the definition before adding usage context.

A `code.symbol` reply carries `uses` only when a read of the uses answered, so an
empty list means the read found no line and an absent key means no uses were read.
When the request asked for uses and the reply has none, `uses_skipped` names why
(`several_definitions`, `read_failed` or `unsearchable_name`), or `uses_truncated`
is true where the token budget withheld the compact block. A compact block whose own
read did not answer has `count: 0` with a `note`; without the `note`, the read found
no site.

`code.search` fields worth knowing: `path_prefix`, `path_globs` / `exclude_globs`
(rg `-g`), `langs` (rg `-t`), `pattern` (constrains both legs to chunks containing it),
`bodies: "none"` (spans and signatures only, the cheapest answer), `token_budget`,
`expand` (one LLM hop to bridge wording to identifiers) and `cursor` for the next page.

For `code.search` and `code.grep` in matches mode, pass the returned `next_cursor` as
`cursor` with the original search arguments to get the next page. Omit `cursor`
when starting a new search with a different query, pattern or filters.

When a cursor has no recorded filter scope, Loom restarts at the first page and
includes a note. Clear any accumulated results before consuming that page. The
HTTP `as_of.page_fallback` is `search_scope_unrecorded` for `code.search` and
`path_scope_unrecorded` for `code.grep`.

`code.grep` includes linked lessons when available. Set `include_lessons: false`
for a follow-up lookup when the relevant notes are already in context.

The lessons an answer carries for its files take `code_state` from a check of
their links against the repository's trunk. On an answer from another branch, a
lesson that check found `fresh` or `moved` reads `code_state: "unknown"`, carries
no `rev` or `code_moved`, and its `use_guidance` never reads
`follow_if_applicable`. A lesson the check found `changed`, `unresolved` or
`missing` reads as on trunk and still asks for a check. `unlinked` and an empty
`code_state` report no check, so they read the same on every branch.

A `code.symbol` lesson compares the branch's own definition with the text the
memory was written against. Where the branch's files cannot be read, the lesson
carries trunk's last `code_state` and `rev`, and its `use_guidance` is decided
with the code state unknown, so it never reads `follow_if_applicable`.

`code.search` has no response token cap by default. Set
`LOOM_CODE_SEARCH_TOKEN_BUDGET` to a positive token count to set a deployment default;
`0` means unlimited. A request's `token_budget` overrides that default, including
`token_budget: 0` for an unlimited response. This applies to HTTP and to an MCP reply
with source, cursor pages and searches across repositories. `top_k` still limits the
number of results per page, and `bodies: "none"` still returns pointers without code bodies.
Small finite budgets prioritize result heads over optional risk annotations.

For a Compose installation, put the variable in the `.env` file beside `compose.yaml`
and recreate the server container after changing it.

### Search replies over MCP

Over MCP a `code.search` reply lists places unless the call passes `bodies: "auto"`.
A place has `path`, `start_line`, `end_line`, `symbol`, `kind`, a `reason` and up to
two matching `lines` of at most 120 characters:

```json
{
  "path": "src/Access/EnabledQuota.cpp",
  "start_line": 212,
  "end_line": 268,
  "symbol": "DB::EnabledQuota::used",
  "kind": "function",
  "reason": "words #2, meaning #7",
  "lines": ["231: if (used > max) throwQuotaExceed(...)", "240: intervals.used[type] += value;"]
}
```

- `reason` is the unit's rank in the lexical leg's pool (`words`) and the vector
  leg's (`meaning`), or the leg that proposed it: `exact name` for a symbol-table
  match, `named in the query` for a definition the query names.
- `lines` are the lines that hold most of the query's words. Each has its line number
  when the indexed body covers the span line for line; a class skeleton's lines have none.
- The first place has `body` in place of `lines` when the source is at most 30 lines
  and it is the only result or its score is at least twice the second's.
- A place also has `description` on the first three results when the index holds one,
  `lessons` when memories are linked to it, `lessons_unread` when the read of them did
  not finish, and `namespace` in a search across repositories. They count toward the
  budget.
- The places fit 600 tokens by the server's estimate of four characters a token.
  Matching lines leave the last places first, then the last places leave and
  `has_more` is true. A call's `token_budget` replaces the 600; `0` is no limit.
  The budget bounds the places alone: the op reads every body without one, so a place
  that fits keeps its lines, and `LOOM_CODE_SEARCH_TOKEN_BUDGET` does not apply.
- The reply has no `next_cursor` unless the call passes `cursor`, a fresh index is
  `as_of.commit` alone, and `abstain` and `matched_files` appear when set. A stale or
  lagging index keeps every `as_of` field.
- `has_more` without a cursor: a larger `token_budget` returns the places the budget
  cut, a larger `top_k` the results after them, and `bodies: "auto"` a cursor to page
  with. A call that passes `cursor` keeps every place of its page, over the budget if
  need be, because its `next_cursor` continues after that page.

`bodies: "auto"` returns the op's page as HTTP does, lean of ranking internals: source,
callees, risk annotations and `next_cursor`. HTTP and SDK replies do not change with
the transport.

### Read caller lessons before editing a dependency

Suppose an indexed Python test calls `App.mount`, a short method that forwards
to `Receiver.register` in a different file. A lesson attached to `App.mount`
says that mounts can repeat. Read the lesson before editing `Receiver.register`
so the change preserves that behavior.

1. In the repository's code namespace, call `code.edit_context` with the indexed
   name or `path:line` of `Receiver.register` as `name` and set
   `include_lessons: true`. Caller lessons require namespace-wide read access.
   If the lesson is in another readable namespace, name it in `lesson_namespaces`.
2. In the definition's `examples`, look for `evidence: "indirect_call"` and
   the indexed name for `App.mount` in `via.symbol`. When Loom returns the
   caller's verified source, `via.context` carries the excerpt and indexed commit.
3. In the same definition's `lessons`, look for `code_state: "fresh"` and the
   returned `via.symbol` in `linked_symbols`. Read the caller excerpt before
   applying the lesson.

Caller lessons must match the returned indexed revision and fit the time and
token limits. Use `code.symbol` to inspect the caller directly when edit
context omits its lessons.

## Follow a specification to code and back

Repository Markdown and imported knowledge documents take different paths. An indexed
`.md` file has a symbol for each heading. Outside fenced code blocks, a backticked
identifier such as `enforce_quota` can create a `reads` edge from that section to a code
definition when the name resolves uniquely in the same namespace. Ambiguous names and
unsupported reference forms create no such edge. This is a recorded textual reference,
not proof that the implementation satisfies the specification.

Use an indexed repository, a token that may read it and the `coding`
MCP toolset. Check the branch and indexed revision before comparing documents and implementation;
editor changes are not indexed. The names below illustrate the call shapes: replace them
with a section and definition returned from your repository, rather than expecting these
example names to exist.

1. Find the specification with `loom_code_search`, using the repository's `namespace`,
   a question such as "where is request quota enforcement specified?", `bodies: "auto"`
   for the section's text, and `path_prefix: "docs/"` when that directory is indexed.
   Read the returned section and copy its exact `symbol` value.
2. Follow that section's recorded references with `code.callees` through `loom_op`:

   ```json
   {
     "op": "code.callees",
     "arguments": {
       "namespace": "code-myrepo",
       "name": "docs.quotas::Quotas::Enforcement",
       "edge_kinds": ["reads"],
       "depth": 1,
       "max_nodes": 20,
       "explain": true
     }
   }
   ```

   Each returned `edges` item names its target in `to_symbol` and `to_symbol_id`;
   `path` and `line` locate the reference in the document. Keep the edge's confidence
   and any ambiguity or truncation warning. `explain` belongs inside `arguments` and
   keeps the full result; ordinary MCP compaction can omit symbol IDs and a repeated
   target name.

3. Read the target and find documents that cite it with `code.symbol` through `loom_op`:

   ```json
   {
     "op": "code.symbol",
     "arguments": {
       "namespace": "code-myrepo",
       "name": "enforce_quota",
       "include_body": true,
       "explain": true
     }
   }
   ```

   Prefer the previous edge's `to_symbol_id` as `symbol_id` when selecting one exact
   definition. `definitions` contains the implementation; `documented_in` lists up to
   five citing sections with their `section`, `path` and `line`. Read those sections
   before describing what they require. An absent link or an elided body does not prove
   that documentation or implementation is absent. For more recorded references, use
   `code.callers` with `edge_kinds: ["reads"]` and inspect the document paths among its
   results.

### Documents outside the repository

An internal document synced into the repository's trunk code namespace is knowledge
content, not a Markdown symbol in that branch's code graph. With a readable
`X-Loom-Code-Scope: acme/code-myrepo` MCP connection, `loom_search` can retrieve the
repository's documents alongside the caller's other content. It has no `namespace`
argument: setting a namespace on a separate code call does not set this connection scope.
A document source must be configured and synced; its worker needs
`LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED`. See [document sources](../knowledge.md#document-sources)
and [search scope](../unified-search.md#which-namespaces-it-reads).

Search for the symbol name and the behavior it implements, then inspect
`structuredContent.knowledge.results`: the MCP text summary quotes only an excerpt.
Preserve the returned `source_uri`, `section`, `revision` and any `locator` when
citing the passage. A knowledge revision is not a Git commit. Repository tags group
ordinary synced documents for retrieval; they do not create symbol edges or grant access.
A retrieved passage that names a symbol still needs an explicit code lookup and a human
or agent comparison. This workflow does not automatically join imported documents to
symbols, verify their claims, or prove that a missing search result means no document
exists. These call shapes are not captured output from a document/code qualification run.

## Structure and change

| Op                      | Use it when                                                                                                                                                                                                                            |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.callers`          | who calls this, `depth` hops; an override also reports the base declaration's callers; with `repo_group`, callers in the group's other repositories through contracts                                                                  |
| `code.callees`          | what this calls, `depth` hops                                                                                                                                                                                                          |
| `code.diagram`          | a Mermaid diagram from the index: `module` (directories and the calls between them), `calls` (a symbol's callers and callees), `service` (a repository group's repositories and the contracts between them) or `change` (a PR, a diff) |
| `code.impact`           | blast radius of a symbol, or of `files` / a `diff`: callers, tests reaching the change, co-change partners; with `repo_group`, the group's repositories that consume the change                                                        |
| `code.test_gate`        | which tests a change obliges, which touched definitions a coverage run measured unexecuted, and which the index links no test to                                                                                                       |
| `code.tests_for`        | which tests cover something                                                                                                                                                                                                            |
| `code.test_home`        | where a new test belongs                                                                                                                                                                                                               |
| `code.coverage_claim`   | "is this already tested?"                                                                                                                                                                                                              |
| `code.verify`           | check one closed-form claim ("A calls B", "X overrides Y") against the index                                                                                                                                                           |
| `code.verify_citations` | resolve every `path:line` / symbol citation in a draft before sending it                                                                                                                                                               |
| `code.path_guards`      | the conditions that stand on the call path between two symbols                                                                                                                                                                         |
| `code.examples`         | real call sites of a symbol                                                                                                                                                                                                            |
| `code.setting_facts`    | what the tree says about one ClickHouse setting (declaration, change history, CI randomization); meaningful only for a ClickHouse source tree                                                                                          |
| `code.rename_plan`      | rename a definition: a diff for `git apply`, and the references the plan could not bind                                                                                                                                                |

`code.callers` / `code.callees` take `min_confidence` to drop parser-tier edges below a
grade (compiler edges are always 1.0) and `include_ambiguous` to add the call sites the
resolver declined as a separate `candidate_sites` block. Read `epistemic` and `causes`
on the answer ([overview.md](overview.md#reading-an-answer)).

`code.callers` and `code.impact` take `repo_group` to add a `cross_repo` block: the call
sites in the group's other repositories that reach the target through an HTTP route it
serves, an IDL message or service it defines, or a package it is published in. The rows
are a lower bound, and so is the answer that carries one. Without `repo_group`, a target
with such a contract, in a namespace a group holds beside another repository, says which
group was not searched (`cross_repo_not_searched:<group>`). The rows, causes and limits
are in [repository groups](repository-groups.md#callers-in-other-repositories).

On the Python parser tier, `edge_kinds: ["reads"]` can follow member access
through a top-level function's typed parameter or an imported value with a
declared type.
The graph records those accesses separately from function calls. It prefers
parser definitions for the same qualified name and can follow compiler-only definitions.

**Example: impact of a diff.**

```python
import subprocess

diff = subprocess.run(["git", "diff", "origin/main"], capture_output=True, text=True).stdout
r = await agent.code.impact(diff=diff, exclude_authors=["me"])
print(r["epistemic"], r.get("causes"))
for row in r.get("co_change_missing", []):
    print("usually changes with this diff:", row)
```

The diff shape returns the functions the changed lines sit in, the tests linked to them,
and `co_change_missing`; `files` alone treats every function in those files as changed.
A line the diff removes sits in a function the index holds. A line it adds sits in a
function of the diff's new side, which `code.impact` reads for an open pull request
(`pr_number`) from its overlay: one the index holds, found by the name the parser gives
it there, or one the pull request adds, which holds its own lines. Without a new side, a
line the diff adds that the unmapped-line rule does not exempt (a blank line or a C++
`//`, prose or doxygen comment line, with the limits in [history and
PRs](history-and-prs.md)) sits in no function, and so does each line of a hunk sent with
its header alone that replaces lines: `causes` holds `unmapped_changes` and `epistemic`
is `lower_bound`. A member line of a C++ or Python class body and a C++ prototype are
placed on the class and the function they declare instead, which join `touched_symbols`
and seed the radius ([history and PRs](history-and-prs.md) lists the rules). A
`touched_symbols` list cut at its cap keeps source rows before test rows, one per file
before a second, and `touched_source_left_out` counts the source rows it leaves out.
`impacted_tests` holds the rows `code.test_gate` lists for the same change at its default
depth, whatever `depth` the radius is walked at, with the same `why` kinds, so the two ops
name the same tests; test-map rows of the impacted paths ride as `test_map` rows. At
most four leads are listed here too, and `code.test_gate` says in `tests_unnamed` how
many more there are.
Both shapes return `owners`: recency-weighted PR authors over the seed paths, with
`exclude_authors` (normally the change's own author) removed. The index holds merged
code, so the diff is read against the branch head; your uncommitted functions resolve
only when they already exist there.

### Draw a Mermaid diagram

`code.diagram` draws one Mermaid flowchart from the index rows; it reads no source and
calls no model. Paste its `mermaid` field unchanged inside a ` ```mermaid ` code
block: the server checks the text against the subset of the flowchart grammar it writes
before it answers, and escapes every label.

- `kind: "module"` draws the directories under `prefix` (default the repository root) to
  `depth` levels (default 2, at most 4), with the call sites between each pair of
  directories summed on one edge. The directories outside the scope that those calls
  reach most are drawn as outside nodes, at most 12. A directory node carries its path
  and file count and no line. Only call edges are drawn (`calls_only` in `causes`), and a
  scope of more than 20,000 files is drawn without edges (`module_edges_skipped`). When
  the edge read stops at its cap, only the strongest call edges are drawn, and when the
  read of the callees' files stops at its cap, the edges to the callees it left out are
  not drawn; either sets `module_edges_capped`.
- `kind: "calls"` draws a symbol's `callers`, `callees` or `both` (`direction`, default
  `both`) to `depth` hops (default 1, at most 3), walked as `code.callers` and
  `code.callees` walk them, on call edges only. Name the symbol with `symbol_id` or
  `name`; a name that resolves to more definitions than `code.callers` walks is refused
  with the first eight of them. A symbol node carries its `path:line`, a file that holds
  two or more drawn symbols is a subgraph, and a symbol the index does not define is an
  external node.
- `kind: "service"` draws the repositories of the repository group `repo_group` and the
  contracts between them: a dotted edge from a repository to each one whose HTTP routes
  it calls, whose protobuf, Thrift or GraphQL types it uses, or whose published package
  it imports, labelled `HTTP`, `IDL` or `package` with the call sites summed over the
  routes, types or packages it reaches. A `namespace` you set must be a member, and its
  node is highlighted. A repository node carries no path or line, `as_of` lists each
  member's indexed commit, and `tier` is `contract` when an edge is drawn, `""` for a
  group with none. The diagram is always a lower bound (`contract_match`,
  `deployment_unknown`): a gateway, a rewrite, a dynamic URL or a client the index does
  not extract hides an edge. A group with a member you cannot read is refused as for the
  other group reads ([repository groups](repository-groups.md#a-groups-services)).
- `kind: "change"` draws the symbols a change touches, highlighted, with their direct
  callers and callees. Name the change with `pr_number` or pass a unified `diff` against
  the indexed commit, not both. A pull request merged inside the indexed commit is drawn
  on the indexed commit's lines; any other is an open one, drawn from its head on the
  mirror. The touched symbols are the ones `code.impact` finds for the same diff, and the
  first 40 are walked one hop on call edges. Past 40 `touched_symbols_capped` is in
  `causes` and the summary names where the rest are listed. An edge whose call site the
  change rewrote is drawn thick (`==>`).

  `unplaced` lists each run of changed lines that no touched symbol holds, once, as
  `path:line`: a run that replaces lines at its first old line, numbered on the indexed
  commit as the node labels are, and a run that only adds lines at its first new line, on
  the diff's new side. An open pull request's added lines are placed on its head. A merged
  pull request's diff is read from its merge back to its parent, so a run of lines it
  added or replaced is named on the indexed commit, and a run of lines it only removed is
  named, and placed, at its line on the parent. A pull request's new side is read for up
  to 50 changed source files. There, a function whose name the file holds a different
  number of times on each side (an overload or a property setter added or removed) places
  none of its added lines, so a run in it is listed. A `diff` has no new side to read, nor
  has a pull request's file past those 50 or not parsed, so there a run is placed on the
  indexed commit. A run that replaces lines belongs to the touched symbol holding its
  first line. A run that only adds lines belongs to the touched symbol holding the line
  above it, or ending just above it past blank lines, unless its first line of code starts
  at column 0 and does not start with `}`, `)` or `]`: that new top-level statement is
  listed.

  At most 50 entries and 6,000 characters are listed, and the summary counts them all. A
  file of a merged pull request that changed since the merge in a way its lines cannot be
  placed is listed too (`drifted_since_merge`). A pull request's diff is read up to
  200,000 characters, whole files first, and the summary counts the source files left out
  (`diff_cut`). [How a change diagram is built](../../architecture/code-index-architecture.md#diagrams).

`max_nodes` (default 60, at most 200) and `max_edges` (default 120, at most 400) cap the
drawing. The nodes past the cap fold into one "N more not shown" node, and `omitted_nodes`
and `omitted_edges` count what was not drawn; a module diagram too wide for `max_nodes`
is drawn a level shallower first. A reply is also cut to fit the 48,000 characters an MCP
client takes inline. `summary` says what was cut and, when something was, the lever still
open: a narrower `prefix`, `direction` or `depth`, or a higher `max_nodes` or `max_edges`.
In a module or calls diagram, a dotted edge is one whose best call site is name-resolved
below confidence 0.8. `node_index` lists each node's Mermaid id, label, path, line and
symbol id.

A reply is kept per indexed commit and graph state, so a second identical call answers
from that store with `cached: true` and reads no graph rows. A change diagram of a pull
request is kept under its merge commit, or for an open one under its head and merge base,
so a push draws it again. A change diagram of a `diff` is the caller's own content: it is
kept only in the web process that drew it, for five minutes and for that caller alone,
never in the shared store, so with several web processes a repeat may be drawn again. A
compiler tier landing or a name-table repair at the same commit draws the diagram again,
and a reply drawn while a read degraded is not kept. A service diagram is kept for 5
minutes by the server that drew it, keyed by every member's graph state, so a member that
ingests draws it again; the group is authorized on every call before that store is read.

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.diagram" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-myrepo","kind":"calls","name":"handle_code_read","direction":"callers"}'
```

### Check function changes and API contracts

Use `code.impact` to find indexed callers and the tests linked to a proposed change.
Read `epistemic` and `causes` before treating the result as a complete dependency
list. Dynamic calls and consumers outside the indexed repositories can be missing.

For an API change, check the consumer contract as well as the call graph. For
example, making an optional request field required can break an existing client
without changing any indexed call site. Compare the request and response schemas,
required fields, status codes and error behavior, then check the expectations of
the clients that use that interface.

Report the indexed revision, the callers and tests found, the contract checks
performed, and any consumers outside the available scope. A caller list identifies
where to investigate; it does not establish that an API remains compatible.

### Rename a symbol

`code.rename_plan` answers a rename of one definition as a diff `git apply` takes. The
plan is read from the indexed commit (`as_of`); nothing is written to the repository,
the mirror or the index. Python (`.py`, `.pyi`), TypeScript (`.ts`, `.mts`, `.cts`,
`.tsx`) and JavaScript (`.js`, `.mjs`, `.cjs`, `.jsx`) are planned; a definition in any
other language answers `unavailable` with `language_unsupported`.

Name the definition by `name` (a qualified name, `path:symbol`, or `path:line` of the
definition's own line) or by `symbol_id`, and give `new_name`. `changed_paths` lists the
files that differ from `as_of` in your checkout: the plan never edits them and lists
their sites as `changed_since_index`. `include_mentions` lists the comments, strings and
other files that name the definition; without it, `mentions_count` still counts them.

The reply holds, in this order: `verdict`, `epistemic`, `causes`, `next_steps`, `as_of`,
`target`, the counts, `unresolved`, `mentions`, `candidates`, the page's `files` and
`diff`, `next_offset`, `plan_id`, `trace_run_id`, `patch_command`, `apply` and
`local_check`.

| `verdict`            | Meaning                                                                                                                                                                      |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `complete`           | every reference to the definition in the code at `as_of` is in the diff; `epistemic` is `exact`; a TypeScript or JavaScript plan never answers it                            |
| `review_unresolved`  | apply the diff, then fix each `unresolved` site                                                                                                                              |
| `capped`             | the rename is too large for one plan (files, edits, candidate files, bytes or unresolved sites)                                                                              |
| `invalid_identifier` | `new_name` is not a name the definition can take; the cause says why                                                                                                         |
| `shadowing`          | the new name would capture or be captured by another binding; the sites are in `unresolved`                                                                                  |
| `ambiguous`          | the name matches several definitions; pick one of `candidates` by its `symbol_id`                                                                                            |
| `unavailable`        | the plan cannot be made here: no index head, no mirror, the mirror is behind, a language or kind the plan does not rename, no parser, or a definition the parse cannot place |

Each `unresolved` entry is `path:line:text` with a cause, and `next_steps` gives one step
per cause. The causes say why a site is not in the diff: a receiver whose type the index
does not know (`dynamic_dispatch`), a lookup by a string (`name_in_string`), a string
annotation, an import whose module is not an indexed file, a star import, a CommonJS
export or require, or a dynamic import (`commonjs_module`), a weak or ambiguous binding,
another class of the hierarchy that defines the member (`override_family`), a base class
outside the index (`external_base`), or a file the plan could not edit as a whole:
changed locally, not yet read by the index at `as_of`, not parsed cleanly or in time,
outside the index, not UTF-8 or too large. A file with one such site keeps none of its
edits, and its other sites are listed as `file_not_edited`: a partly renamed file neither
parses nor resolves. A component file (`.vue`, `.svelte`, `.astro`, `.mdx`) that names
the definition is listed as an unresolved site and never edited.

In TypeScript and JavaScript, a name the plan cannot prove is another binding is a site
too:

- a free name;
- a member read through a value whose type the plan does not read, or through a
  namespace import of another repository module;
- a property an object literal names, or `{ name }` in an assignment's pattern;
- a read inside an enum's body of a name that a body of that enum declares, or inside a
  namespace's body of a name that any namespace's body in the file declares: TypeScript
  merges those bodies, a namespace's under any spelling of its path (`namespace A.B`,
  `namespace A { namespace B }`);
- an import of the name from the definition's file when that module does not export the
  definition under it (no `export` names it, or `export default` does);
- a name in a declaration file or JavaScript file beside the definition's file that does
  not declare the definition;
- any name in a file with a `declare module "name"` or `declare global` block, whose
  declarations merge into bindings outside the file.

A JSX tag that starts with a lowercase letter (`<title>`) or contains `-` (`<my-title>`),
and a namespaced JSX name (`<svg:title>`, `xlink:href`), is a string that JSX passes to
`createElement`, so it is a mention. Any other tag reads its variable, so a new name that
starts with a lowercase letter is a `shadowing` conflict at each JSX tag of the
definition (`<Card />` would become `<card />`, an element).

Scope rules bind a TypeScript or JavaScript plan, not a type checker, so it is never
`complete`: its causes hold `scope_only`. After applying it, run the project's type check
and tests.

Pages hold whole files. Pass `next_offset` as `offset` for the next page; every page
applies alone, and `plan_id` is the same on each page of one plan. Apply the whole plan
with `patch_command`, which runs the `loom` CLI and pipes every page to `git apply`,
rather than retyping `diff`: a typed diff loses the carriage returns of a CRLF file. When
`patch_command` fails, pipe each page's `diff` to the `apply` line instead. A plan that
edits no file answers an empty `patch_command`: fix its `unresolved` sites. Over HTTP,
`format: "patch"` answers every page's diff in one reply. After applying, run
`local_check`: it lists the old name in the files your checkout changed since `as_of`.
[Rename a symbol with a plan from the code index](../../guides/rename-a-symbol.md) walks
through it with `loom rename-plan`.

A plan is cached per indexed commit, so a second call for the same rename, and each later
page, runs no search and no parse: it reads only the blobs of its page's files. A call
that runs out of parse time answers `review_unresolved` with `parse_deadline` sites and
caches what it parsed; the next call parses only the files that are left.

### Find the tests a change obliges

`code.test_gate` takes `files` and/or a `diff` against the revision the index holds: the
working tree against `HEAD`, a pull request against its merge base. Each changed line
touches the innermost function or class it sits in, so a diff with three lines of context
touches only the definitions it edits. Added lines that replace nothing touch the
definition that holds the lines on both sides of them. When the diff carries its lines
and not only its hunk headers, the added text decides two more cases: lines that are all
decorators touch the definition below them, and in Python a run indented as deep as the
line above it touches the definition that line ends. A Python decorator the diff removes
or replaces directly above a `def` or `class` is a line of that definition as well, so
it touches the function and not the class around it. Text added directly above a
definition is otherwise a new definition, which the index does not hold. A run added after
a definition's last line and indented less than that line is not placed: the index holds
no column for a definition, so the run may sit in that definition or in one around it (a
method appended to a class whose last line is its last method's). A changed line outside
every definition, or one that is not placed, touches nothing and adds `unmapped_changes`
to `causes`; so does a changed source file that touches no definition.

Each row of `tests` is one test file with the kind of evidence in `why`, strongest first:

- `changed_test`: the file is in the diff. It says nothing about a touched definition; a
  changed test runs.
- `coverage`: an imported coverage run the index verified measured the file executing a
  touched definition, named in `links_to`. `confidence` is the specificity of the test-map
  row that says so: how few tests share the most specific line the file's tests run. When
  a call chain links the file too, `evidence` names the chain's test and the row carries
  its `hop`, `callers` and `via`.
- `static_call`: a call chain links one of the file's tests to a touched definition
  (`links_to`), with the `hop` of the file's surest test and how many of its definitions the
  walk reaches (`callers`). The surest test is one that uses a touched definition itself,
  then one that uses it through a test helper, then the nearest.
- `stem_partner`: the file is named after an edited file: the `named_for` file of a
  Python module, or a test-map row whose name holds the stem of an edited file. It says
  nothing about a touched definition.
- `test_map`: mined history ties the file to an edited file, and says nothing about a
  touched definition. The history is the merged changes the indexed commit contains,
  as of the last `code_graph_stats` pass
  ([the bound](history-and-prs.md#history-stays-inside-the-indexed-head)). `evidence`
  names the methods that mined the row. A row the file changed with in merged PRs
  (`pr_cooccurrence`) comes first, then a row that names the file (its path, an include,
  a name it registers), then a row only a coverage run made: a coverage run
  that measured a touched definition is a `coverage` row of its own, so a run left here
  executed some line of the file, as a suite that calls every function of a directory
  does for each of them.
- `file_neighbor`: the file calls `callees` other definitions of the edited files and says
  nothing about a touched definition. Neighbours are a lead when little else is known:
  they are listed only while the other kinds leave fewer than four rows, and never more
  than fill the list to four.

A `static_call` row carries `via` when the chain does not start at the definition itself:
`constructor` (the test calls the class of a touched `__init__` or `__new__`, or a subclass
that inherits it), `enclosing` (it calls the function a touched nested function is defined
in) or `fixture` (it reaches through a fixture). Within a kind a file a call chain names a
test in is first, the nearest hop before the others, then the file linked to more of the
touched definitions, then the one with more `callers` (its definitions the walk reaches),
then the surer `test_map` class above, then the more specific `coverage` or `test_map` row.
A test file is listed once, under its strongest kind.

One row stands ahead of its kind. The test file named after an edited Python module
(`test_foo.py` for `foo.py`) carries `named_for` with the module's path and comes right
after the `changed_test` and `coverage` rows: the repository keeps the module's tests
there. The index reads the name from its file table, so the row needs no test-map row and
no call chain; it is a `stem_partner` row unless a call chain links the file too. Of
several files that carry the name, the one that shares more directories with the module
is the named one. A tie names none, and a package's `__init__.py` has none.

A `static_call` row whose test uses a touched definition only through another definition, a
`test_map` row and a `file_neighbor` row are leads: a base class that every test reaches
through its subclasses, a suite that runs every function of a directory, or a file many
tests call into, links to dozens of test files. `tests` names at most four leads, the
strongest first, beside every row of another kind, and `tests_unnamed` counts the leads left
out. The file named after an edited module is never a lead, however the index reaches it. A
`test_map` row of a file changed with the edited file in merged PRs ranks among the
`static_call` rows: a lead, after the rows that say `must_run: true`, the leads whose test
uses the change through a test helper and the one-hop leads, and ahead of a lead chain of
two or more calls. The cut does not fall between `file_neighbor` rows the order cannot tell
apart: when the fifth lead is as strong as the fourth, every neighbour of that strength is
left out, so seven files that each call one definition of the edited file name none.
`static_call` and `test_map` rows of one strength are cut by path: a change a call chain
links to tests always names one. `tests_unnamed` is a lower bound: the index reads at most
200 test-map rows and 200 neighbour files, and counts no neighbour beside four or more other
rows. It is 0 when four or fewer rows are leads.

Each row says `must_run`, and `must_run_total` counts the rows that say `true` before
`limit`. A `changed_test` or `coverage` row, a `static_call` row whose test uses a touched
definition itself, and the file named after an edited module say `true`: they are the tests
to run first. A test uses a definition itself when it calls it (or the class of a touched
constructor), reads or writes it, or takes it as a fixture: one hop. The order lists these
rows ahead of every other row, and the named file is never a lead, so the cut above never
drops one. The named file says `true` because the repository keeps the module's tests there,
not because its name says anything about a touched definition. A `static_call` row whose
test reaches the change only through another definition says `false`: a test helper, a chain
of two or more calls, a call of the function a touched nested function is defined in (which
need not run the nested one), or an override or a subclass, as a test double is. The other
`stem_partner` rows, and the `test_map` and `file_neighbor` rows, say `false` too. Those
rows may not run the changed code, and a caller with a budget can leave them out. A coverage
run or a changed test file makes a row `true` whatever the call chains say.

A review brief names the first five `must_run` tests of this list, one per test, in its
`tests` section's `run_first` row, and counts the `must_run` and the other test files it
leaves out ([review briefs](history-and-prs.md#review-briefs-and-conventions)).

The gate reads a test file (one under a test directory such as `tests/`, `test/` or `spec/`,
or a test-named file such as `foo_test.go`) as a test, except a definition there that other
tests call or take as a fixture (a `conftest.py` fixture, a builder): that is a helper. A
test uses the change through a helper when the helper uses a touched definition itself or
through another helper (a fixture built on a fixture): its row says `false` and comes first
among the leads. The row of a file whose only use of the change is a helper says `false`
too. A function of a source file passes nothing on: a test that calls one is a lead. No path
rule tells a helper from a test in every language, so the index reads some files as what
they look like:

- A helper whose callers the walk does not read says `true` like a test when it uses the
  change itself: any helper at `depth` 1, and one at the first hop whose callers fall past
  the hop's row limit, which the `truncated` cause says.
- A test that another test calls reads as a helper, and its file's `static_call` row says
  `false` unless another of its tests uses the change itself.

The touched definitions land in two lists with different meanings:

- `untested` holds the definitions an imported coverage run measured unexecuted, with the
  run's `commit`. It is empty unless such a run exists at a revision the index verified.
  The run is read against a definition's body: the lines after the first of every extent
  a tier holds of it at the run's commit. The first line is the declaration, which runs
  when the module is imported, under whichever test imports it first; whether it ran says
  nothing about the body, so a definition the index holds only a one-line extent for is
  never measured. The statements of a class body also run at import: a class reads
  executed when a test is the first to import its module. Definitions that share a name in
  one file, such as a property's getter and setter, are touched and measured apart.
- `unlinked` holds the definitions no coverage run measured and no call chain links a test
  to. It does not say that no test runs them: tests reach code through fixtures,
  string-dispatched entry points and public APIs the call graph holds no edge for. A
  `stem_partner`, `test_map` or `file_neighbor` row never takes a definition off this list.

`obligations` is true while `tests` or `untested` is non-empty, whatever each row's
`must_run`, so a change whose only leads are neighbours of one strength, all counted in
`tests_unnamed`, obliges none. A green test says as much as its row's `why`: a `coverage`
test was measured executing a touched definition; a `static_call` test is linked to one by a
call chain and usually, not always, runs it; a `stem_partner`, `test_map` or `file_neighbor`
test is about the file and may not run the changed code. `epistemic` is `measured` when a
verified coverage run settled every touched definition, every changed line sat in one and
every changed source file touched one, and `lower_bound` otherwise; the op never answers
`exact`. `causes` lists what limits the answer under either value: the call graph's own
causes limit `tests`, and `truncated` also says that the read of the coverage rows was cut.
A change of test files only touches no source definition: it is `lower_bound` with no cause,
because the gate lists the changed tests and does not look for the tests that use a changed
test helper.

`at_commit` takes a commit, such as the merge commit of a reviewed PR, and answers as of
it: a replay or a backfill sees the tests a reviewer had at the merge, not the regression
test a later fix added. The index keeps only the indexed head's rows, so the gate keeps
the head's links and checks every test file they name against the namespace's mirror. One
`git cat-file --batch-check` at the commit and at the head reads those files and the
change's source files:

- A test file the index rows name that the commit does not hold is left out, and
  `at_commit.dropped` counts these files.
- A test file the commit holds with other content than the head's stays, and a row the
  index derives from it carries `changed_since_at: true`; a `changed_test` row is the
  caller's own and carries none. A test or a call added to it after the commit still
  links. So does a call added after the commit to any other file on the chain: only the
  test file's own change is flagged.
- A test the commit held that the head no longer links is not listed: the answer is the
  head's links filtered to the commit, so a test file deleted or renamed after it, a call
  removed after it, or a test file a later one of the same name displaced, is missing.
- The change in `files` and `diff` is the caller's own and is read as sent: its test files
  are never left out or counted. Its hunks land on the head's definitions, and a file in
  `files` alone touches every function the head holds in it. So when a changed source file
  differs between the commit and the head, its rows in `touched_symbols` and `unlinked`
  carry `changed_since_at: true`.
- A coverage run counts only at a commit that `at_commit` contains. A kept coverage link's
  `confidence` is still the highest across all of that test file's coverage rows, so it
  can come from a run `at_commit` leaves out. The test map's rows a coverage run wrote are
  left out, as they do not say which run wrote them. `untested` is empty: only a run at
  the indexed head counts a definition unexecuted, and the commit does not contain the
  head.

An answer at a commit older than the head is `lower_bound`, with `head_links` in `causes`
when the change has a source file (a change of test files only reads nothing of the head),
and `by_hop_counts` counts the nodes kept. At such a commit the test map's read (200 rows)
and the file-neighbour read (`LOOM_CODE_TEST_NEIGHBOR_ROWS`, 200 by default) each take one
row past their cap. When that row comes back and `at_commit` leaves some of the rows
within the cap out, the rows past the cap were never checked: `tests_capped` is true and
`truncated` is in `causes`. `at_commit` set to the head answers as the gate does without
it.

`code.tests_for` takes the same `at_commit`. It reads up to 500 of the head's matching
tests (with `closest`, its candidates: 400, or `limit` when larger) and every CMake list
whose source globs cover an asked `builds` path, leaves out the files the commit does not
hold and flags the changed ones before it applies `limit`. Its `at_commit.dropped` counts
the files left out of what it read. When it leaves out every test it read while more
match, the empty page is `truncated` with no `verdict`: it says nothing about the tests it
did not read. With `closest` it reads one candidate more than the head's read to tell
whether more share a facet, and scores the same candidates as the head; when more do, the
answer is `truncated`. As for the gate, the answer is the head's matches filtered to the
commit: a test the commit held that the head no longer matches (deleted, renamed, or the
statement removed after it) is not listed. So when nothing matches at an older commit,
`verdict` is empty, not `no_match`; `not_covered` still names a kind the namespace's lanes
never wrote.

The commit must be one the indexed head contains
([the bound](history-and-prs.md#history-stays-inside-the-indexed-head)), on the mirror
of the namespace's repository entry; `at_commit` equal to the indexed head's full sha
reads no mirror. A namespace no entry indexes is refused for any other commit with
`no_git_mirror: the namespace has no repository entry` and reads no mirror, the scalar
entry's (`LOOM_CODE_*`) included. A namespace with no indexed head, a commit the mirror
lacks or places outside the indexed head, an abbreviation that matches more than one
object on the mirror and no single commit, or hex that git reads as a branch or tag name
whose commit's sha does not start with it, is refused with a validation error that names
why: the last one asks for the full sha, which git always reads as the commit. The refusal
of a commit the mirror lacks or places outside the indexed head carries
`reason: outside_indexed_head`, so a client can tell a commit the index has not reached yet,
as right after a pull, from the other refusals. An entry's mirror that is still cloning,
retrying a failed clone or has not fetched the indexed head yet answers 503
`BACKEND_UNAVAILABLE` with a retry hint when this host clones or fetches it (the entry
names a remote this host may reach): the read starts that clone or fetch. Otherwise what
the mirror lacks is refused. A git call that fails or times out answers 503 too. No
refusal falls back to an answer at the head.

## History, PRs and releases

These read the PR plane that the `code_pr_history` worker fills from GitHub
(`LOOM_CODE_PR_HISTORY_ENABLED`). A release-branch namespace's history holds the PRs
merged into that branch. How the plane is filled, and bisect and backports in depth, are
on [history-and-prs.md](history-and-prs.md).

| Op                       | Use it when                                                                                                                                       |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.context_pack`      | briefing for a PR (`pr_number`), for a change you are about to make (`task`), or the repository; `sections` keeps only the blocks you will act on |
| `code.history`           | merged PRs that touched a symbol or a path                                                                                                        |
| `code.symbol_history`    | merged PRs that changed one symbol, between two releases                                                                                          |
| `code.blame_range`       | merged PRs behind a line range                                                                                                                    |
| `code.why`               | why lines exist: the merged PRs that last changed them, the runs you can read behind each, and the decisions linked to the file                   |
| `code.review_brief`      | what reviewers checked on a merged PR                                                                                                             |
| `code.conventions`       | the repository's recurring review checks, over one PR                                                                                             |
| `code.pr_check`          | before opening a PR: does a PR like this already exist (merged, open or closed)?                                                                  |
| `code.bisect_candidates` | which merged PRs could have introduced a bug, from frames, paths, symbols and a good/bad window                                                   |
| `code.backport_gap`      | which release branches still carry the bug one fix removed                                                                                        |
| `code.backport_gaps`     | the set-wide report of fixes labelled for backport that some branch lacks                                                                         |
| `code.first_build`       | which CI build first carried a commit                                                                                                             |

**Example: duplicate check before a PR.**

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.pr_check" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-myrepo","title":"Retry quota refresh on 503","paths":["src/quota/limiter.py"],"symbols":["QuotaLimiter::refresh"]}'
```

`verdict` is `duplicate_of` (an open PR is doing this, or a merged one did), `related`
or `none`; items carry state, score and evidence lines. The check is heuristic and makes
no GitHub call; a title alone never reads as a duplicate.

## Status and administration

| Op                      | Role   | Returns                                                                                                                                                                                                                                                         |
| ----------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.repos`            | viewer | readable entries with freshness, access and bootstrap stage; `repo` / `repos` narrow it to one checkout (a fork named by its `github.com` URL resolves to its parent's index); `groups`, the repository groups holding its namespace                            |
| `code.index_status`     | viewer | watermarks, lags, tiers, `commit_coverage` ([freshness.md](freshness.md#is-one-commit-in-every-tier)), `groups`, the repository groups holding the namespace                                                                                                    |
| `code.coverage`         | viewer | per-language `tier` (`compiler`, `fast`, `text_search_only`), files, chunks, symbols per tier, edges, `text_languages` (source languages held only as text, with the re-read command for one not re-read yet), and `gaps` — what the index does not know        |
| `code.index_errors`     | viewer | files the indexer failed on                                                                                                                                                                                                                                     |
| `code.recent_commits`   | viewer | recently ingested commits                                                                                                                                                                                                                                       |
| `code.context_packs`    | viewer | stored PR packs                                                                                                                                                                                                                                                 |
| `code.outcome`          | viewer | records what you did with a result (`opened_file`, `used_in_answer`, `fell_back_grep`, `ignored`)                                                                                                                                                               |
| `code.changed_paths`    | viewer | the paths that differ between a commit your checkout holds and the indexed commit, from this host's mirror; `known: false` with a `reason` when the list is not complete                                                                                        |
| `code.hook_events`      | viewer | records what a code hook decided about the local reads and searches of one session ([agent-use.md](agent-use.md#what-a-code-hook-records), [`code.hook_events`](../../reference/operations/code.md#codehook_events))                                            |
| `code.agent_use`        | viewer | how coding agents used the index, per repository, client and week: counts only, for a repository, a group or every repository you read ([agent-use.md](agent-use.md#the-adoption-report), [`code.agent_use`](../../reference/operations/code.md#codeagent_use)) |
| `code.agent_sessions`   | viewer | the coding-agent sessions you may see, latest first and paged: everyone's on repositories you maintain, your own elsewhere ([agent-use.md](agent-use.md#sessions), [`code.agent_sessions`](../../reference/operations/code.md#codeagent_sessions))              |
| `code.session_timeline` | viewer | one coding-agent session's code calls and hook decisions in order, by session or run id, with an optional compare ([agent-use.md](agent-use.md#one-sessions-timeline), [`code.session_timeline`](../../reference/operations/code.md#codesession_timeline))      |
| `code.coverage.watch`   | viewer | a `code.coverage.ready` task event on your inbox once a commit is covered; needs writer on the inbox's owner namespace                                                                                                                                          |
| `code.coverage.unwatch` | viewer | drops a pending watch                                                                                                                                                                                                                                           |
| `code.scip_status`      | viewer | the state of an uploaded compiler-tier delta                                                                                                                                                                                                                    |
| `code.refresh`          | writer | trigger an ingest pass now ([freshness.md](freshness.md#pushing-freshness-from-ci))                                                                                                                                                                             |
| `code.scip_ingest`      | writer | upload a compiler-tier delta from an external producer (applied by `code_scip_apply`)                                                                                                                                                                           |
| `code.reindex`          | admin  | move an indexed namespace's ingest watermark to a commit                                                                                                                                                                                                        |
| `code.calibrate`        | admin  | refit the search's noise floor, abstain threshold and confident-hit cosine, the top of the `retrieval_confidence` scale                                                                                                                                         |

Each `code.repos` row names its repository's `default_branch`: the branch the remote's
HEAD named when this host cloned the mirror. It is empty when this host keeps no mirror
of the repository, and on a row you cannot read.

`code.repos` finds a fork's parent by asking GitHub whether a `repos` candidate is a fork.
It asks only about a candidate the request names on GitHub (a `github.com` URL or
`github.com/<owner>/<name>`). A bare `<owner>/<name>` states no host and could be a
repository on another one, so its name is sent to no outside service, and
`LOOM_CODE_FORK_UPSTREAM_LOOKUP_ENABLED=false` stops the lookup for every candidate. The
parent's index is answered only to a caller who can read it.

`code.refresh` and `code.reindex` refuse an entry another Loom instance indexes
(`indexer: external`) with a 422 `INDEXED_ELSEWHERE`: this deployment runs no ingest pass
for it ([repositories.md](repositories.md#operator-configured-repositories)).

Adding, branching, restricting and removing repositories (`code.repo.add`,
`code.repo.remote_branches`, `code.repo.add_branch`, `code.repo.set_access`,
`code.repo.set_source`, `code.repo.remove`) are on
[repositories.md](repositories.md).

Listing, setting and deleting repository groups (`code.repo_group.list`,
`code.repo_group.set`, `code.repo_group.delete`) are on
[repository-groups.md](repository-groups.md).

## Related

- [overview.md](overview.md) — tiers, language support, reading an answer
- [freshness.md](freshness.md) — `as_of`, commit coverage, CI refresh, coverage watches
- [history-and-prs.md](history-and-prs.md) — the PR plane, bisect, backports
- [Python SDK reference](../../reference/python-sdk.md), [MCP reference](../../reference/mcp.md)
- [operations reference](../../reference/operations.md#code) — generated arguments

### Response token limits

Code retrieval returns selected context without an implicit token cap. `code.symbol`,
`code.enclosing`, `code.outline`, `code.trace`, `code.context_pack`, `code.map` and
`code.review_brief` default `token_budget` to `0` (unlimited). A positive value opts
into a cap. Symbol lookups return complete retained bodies, including large containers;
explicitly capped container lookups can return a skeleton and member outline.

A `code.read` scope bundle (`prefix`) always has a budget: 16,000 tokens by default, at
most 12,000 effective over MCP.

`code.ask` uses `code_ask_token_budget` when the request omits a budget; the setting
defaults to `0`. An explicit request value of `0` overrides a finite deployment cap.
Attached file lessons use `code_result_lessons_tokens`, also unlimited by default.
The internal code grounding reads for memory questions likewise default to no token cap.

For search and grep matches, a file with a lesson linked to a returned definition
can omit ordinary lessons linked only to other definitions in that file.
File-level results keep their wider scope. Constraints, decisions, pins, file
notes and uncertain links stay eligible. `lessons_left_out` includes omissions.

Result counts, requested body modes, access checks, source completeness checks and
execution deadlines still apply. Unlimited does not reconstruct source absent from the
index. Model generation limits are separate from retrieval context limits.
