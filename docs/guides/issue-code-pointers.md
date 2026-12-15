---
title: Code pointers for a coding agent's task prompt
description: Before a coding agent starts on an issue, ask Loom once where the code is and put a short block of file and line pointers at the top of its task prompt. One SDK method or one command builds the block the coding-agent plugins build, and Loom makes no text-generation call for it.
---

# Give a coding agent code pointers before it starts

A pipeline that hands issues to a coding agent can ask Loom once, before the agent
starts, which places in the code the issue is about, and put a short block of pointers
at the top of the task prompt. `agent.code.pointer_block` in the Python SDK,
`agent.pointerBlock` in the TypeScript SDK and the `loom pointers` command build that
block. It is built by the rule of the coding-agent plugins' prompt hook: the same
query, and the same gate and text for the same answer
([what the plugins do besides](#the-same-block-as-the-plugins)). Loom answers the request from its
index: it embeds the query once with the deployment's embedding model and makes no
text-generation call. This page covers what to index first, how to build the block,
what is sent, when nothing is sent, what the pattern costs and its limits.

The pipeline owns the agent, its tools and its prompt. Loom is called by the pipeline,
not by the agent: the agent needs no Loom tool, plugin or credential. An agent that
does run with a Loom plugin needs one switch
([below](#with-a-coding-agent-plugin-installed)).

## Index the repository first

The request reads a code namespace, so [add and index the repository](../features/code-index/repositories.md)
before the first task. One namespace is one branch.

The index follows that branch. The `code_ingest` worker fetches a configured repository
every `LOOM_CODE_INGEST_INTERVAL_SECONDS`; a post-merge job that calls `code.refresh`
indexes a merge at once ([pushing freshness from CI](../features/code-index/freshness.md#pushing-freshness-from-ci)).

The pointers are those of the indexed commit; `code.index_status` names it and says
how far the index trails the branch. An agent that starts from another commit, or from
a branch the namespace does not track, finds the same definitions at other lines.

The pipeline's token needs the `viewer` role on the code namespace
([who can read](../features/code-index/repositories.md#who-can-read)).

## Build the block

These SDK methods and the `loom pointers` command need Loom 1.4.1 or later: install the
[Python SDK](../reference/python-sdk.md#install) (`python -m loom pointers`) or the
[TypeScript SDK](../reference/typescript-sdk.md#install).

In Python:

```python
from loom import Agent

async with Agent("acme", "code-myrepo", "issue-pointers") as bot:
    block = await bot.code.pointer_block(issue_text, namespace="code-myrepo")
prompt = f"{block}\n\n{task_prompt}" if block else task_prompt
```

In TypeScript:

```ts
const block = await bot.pointerBlock(issueText, { namespace: "code-myrepo" });
const prompt = block ? `${block}\n\n${taskPrompt}` : taskPrompt;
```

From a shell, with `clickhouse-loom` installed, the command reads the task on standard
input and prints the block:

```bash
block=$(LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… \
  python -m loom pointers --namespace code-myrepo < issue.md) || block=
```

To run `loom pointers` directly, install both the server CLI and the Python SDK in
the same Python 3.12 or later environment. From the repository root:

```bash
python -m pip install -e . ./sdk/python
```

| Python            | TypeScript       | Command             | Meaning                                                                                                          |
| ----------------- | ---------------- | ------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `namespace`       | `namespace`      | `--namespace`       | The code namespace to search. Required.                                                                          |
| `top_k`           | `topK`           | `--top-k`           | The most pointers listed, 1 to 5. Default 3.                                                                     |
| `checkout_prefix` | `checkoutPrefix` | `--checkout-prefix` | Written before each path, such as `repo/`, when the checkout is a subdirectory of the agent's working directory. |
| `org`             | `org`            | `--org`             | The namespace's org. Default: the Agent's org, and for the command the token's.                                  |

The result is the block, or an empty string when there is nothing to send
([below](#send-nothing-when-the-index-does-not-stand-behind-its-answer)). The command
prints nothing in that case and exits 0. A request that fails raises in the SDKs; the
command prints nothing on standard output, says why on standard error and exits 1.
Either way, start the agent with no block.

The rule that builds the block runs in the client, so only these two SDKs carry it. The
generators of the Go, Rust and Ruby SDKs write one method per operation and nothing
else, and the Java and .NET clients cover the memory operations. A pipeline in another
language runs the command.

## What is sent

One `code.search` request with this body:

| Field             | Value            | Why                                                                                                            |
| ----------------- | ---------------- | -------------------------------------------------------------------------------------------------------------- |
| `query`           | the request text | At most 2,000 characters of the request inside the prompt, with credentials replaced (below).                  |
| `top_k`           | `3`              | The block lists the places among the first results. `top_k` raises it to 5 at most.                            |
| `bodies`          | `"none"`         | Each result is a pointer with no source.                                                                       |
| `token_budget`    | `600`            | The reply's ceiling, whatever the deployment's default budget is.                                              |
| `annotate`        | `false`          | No risk annotations: the block does not print them.                                                            |
| `include_lessons` | `false`          | No memories about the files: the block does not print them.                                                    |
| `rerank`          | `"none"`         | No reranker, whatever `LOOM_CODE_SEARCH_RERANK_DEFAULT` names.                                                 |
| `llm_legs`        | `"none"`         | No model-backed leg, whatever the deployment configures ([below](#the-request-makes-no-text-generation-call)). |
| `expand`          | not sent         | The op's default: no query expansion.                                                                          |

`loom.pointers.search_request(prompt)` in Python and `pointerRequest(prompt)` in
TypeScript return this body without sending it.

The query is built in three steps, in the client:

1. **The request inside the prompt.** A prompt that wraps its request in a
   `<question>`, `<task>`, `<issue>`, `<request>`, `<query>` or `<problem>` block, or
   that opens as a card of `label: value` lines with a request field, is searched with
   that request alone. Sentences that only tell the agent how to work or answer
   ("Do not edit the tests.", "Reply with a JSON list.") are left out: their words
   match CI scripts and tests, not the code the request is about. A request that holds
   three or more Markdown heading lines outside fenced blocks is a filled-in form:
   those lines and the `_No response_` lines of empty fields are left out too, unless
   what is left has under 12 characters or one word. A repository keeps the same
   headings in its issue template, and the search ranks that first.
2. **Credentials are replaced with `[redacted]`.** Private keys, cloud, code-host and
   chat tokens, `password=…` and `api_key: …` assignments, signed tokens, bearer and
   basic credentials and URL passwords. This covers common shapes only: remove a
   credential of another shape from an issue before sending it.
3. **The text is cut at 2,000 characters.**

Nothing else of the prompt leaves the process. Whether the prompt names a file or a
definition is read from the whole prompt in the client. Loom keeps the query text in its
search trace (`loom.code_search_trace`) for 180 days
([retention](../features/memory/retention-and-erasure.md)).

## Put the block at the top of the prompt

```text
Loom index pointers for this prompt, candidates: Read a line range to check one, search if none fits:
- src/uploads/client.py:20-23 uploads.client::Client::put
- src/uploads/retry.py:6-15 uploads.retry::retry_upload
```

An entry is `- <path>:<first line>-<last line> <name> — <signature>`, the signature cut
at 80 characters and present only when the search resolved an exact name. The block
lists the answer's places to edit:

- In Python, C and C++, TypeScript and JavaScript, Go, Rust and Java source a place is a
  definition (`function`, `class_skeleton` or `symbol`). A file's leading comments and
  imports and its module-level code are left out.
- In C#, PHP, Kotlin, Swift and Scala source a place is any unit but the file's leading
  comments and imports (`file_header`). These languages' parsers write a class's head,
  fields, constants and properties as `other`, as they write top-level code, and a file
  of theirs the index still holds as text is line windows, all `other`.
- A unit of any other file is a place whatever its kind: a line window of a file the
  index reads as text, a schema, configuration.
- A test, or a file of a test data directory, is a place when the request asks for tests
  or the prompt names its file. A document is one when the request asks for
  documentation or the prompt names its file. A numbered Python migration, a C or C++
  file in a directory below a directory named `external`, a top-level `extern` or
  `release` directory, a packaging script and the top-level `pyproject.toml` are places
  only when the prompt names the file.
- A class and its own methods send one pointer: the method the prompt names, else the
  class when the prompt names it, else the one the index ranked first. A range over 200
  lines gives way to a definition the answer holds inside it, and is otherwise listed as
  its first line and its length.
- The highest-ranked place in the file of the answer's first result is listed first,
  also when that result is no place itself or is sent as a definition ranked below
  another file's. The other entries keep the index's order, as all do when that file has
  no place. A span is listed once.
- Paths are relative to the repository root, after the checkout prefix when one is
  given, and the lines are those of the indexed commit.

Put the block first, then a blank line, then the task. The lead line calls the entries
candidates and tells the agent to check one or search. Keep that wording: a prompt that
tells the agent to edit the listed code turns a wrong pointer into a wrong change.

## The same block as the plugins

One fixture of prompts, answers and the request and block expected for each holds the
rule: `integrations/claude-code-plugin/tests/fixtures/pointer-block.json`. The plugins'
tests (`integrations/claude-code-plugin/tests/prompt-pack.test.mjs`), the Python SDK's
(`tests/unit/test_sdk_pointer_block.py`) and the TypeScript SDK's
(`sdk/typescript/src/pointers.test.ts`) run every case against the function each one
ships. For the same prompt the three send the same query, and for the same answer they
build the same block, byte for byte.

What the plugins do and the SDKs do not:

- **Send the request with its lines.** Beside a query that is not the whole request
  (a request of several lines, or of more than 2,000 characters) a plugin sends up to
  20,000 characters of the request with its line breaks, credentials replaced
  (`report`). The index reads the definitions the text names from it: the frames of a
  pasted traceback and the names spelled as code. With
  `LOOM_CODE_SEARCH_REPORT_PROSE` on it also searches a long report by the prose of
  that text, whose line breaks tell a pasted code block from a sentence
  ([query patterns](../architecture/code-index-architecture.md#query-patterns)). That
  page also gives the rule for a long report that pastes a block: a name the report
  writes without an owner places no class, struct or Java record. The SDKs send the
  query alone, so for a request a plugin sends with its lines the two searches can
  answer differently.
- **Name themselves in the search trace.** A plugin's request carries
  `consumer: "claude-code-prompt-pack"`. An SDK's carries the consumer its Agent was
  built with and none otherwise: build the Agent with one (`consumer="issue-pointers"`)
  to tell its searches apart in `loom.code_search_trace`.
- **Find the code namespace.** A plugin looks the checkout's remotes up in the index and
  sends nothing for an unindexed checkout. The SDKs are told the namespace.
- **Answer three questions about a named definition directly.** "Where is `X`
  defined?", "Who calls `X`?" and "What would changing `X` affect?" get the definition,
  its callers or its impact from a plugin. The SDK method returns an empty string for
  them: call `code.symbol`, `code.callers` or `code.impact`.
- **Ask for the pick.** For a prompt that reads as a bug report a plugin's search
  asks for the listwise pick and sends the answer by the model's word
  ([the pick](../features/integrations/claude-code.md#model-picked-pointers-for-a-bug-report)).
  With `LOOM_PROMPT_PACK_MIN_CONF` unset, at a `medium` or `high` `retrieval_risk` it
  still sends the first pick of an answer the model words `high` or `medium`. The
  SDK method never asks for it, so every answer of its search is held to
  [the low-risk label](#send-nothing-when-the-index-does-not-stand-behind-its-answer).
- **Print the cause sentence.** After a pick the model is confident of, the server's
  answer can carry one sentence that states the cause (`pick_cause`), and a plugin
  prints it as the last line of the block, under a label that calls it unchecked:
  `Cause (a candidate a model wrote from the indexed code, not checked): <sentence>`.
  An SDK's answer has no
  pick and so no sentence: its block ends with its last pointer.
- **Count a first pick outside the definitions as a place.** The first result of an
  answer the pick model words `high` or `medium` is a place also when it is module-level
  code or the lines of a class outside its methods. An SDK's answer has no pick, so the
  rule for its first result is the rule for every result.
- **The install's options.** The test line under the pointers reads the checkout, and
  `LOOM_PROMPT_PACK_MIN_CONF` changes the gate. The SDK method has the default gate and
  no test line.
- **Replace their own Loom token by its text.** An SDK keeps no readable copy of its
  key. A Loom token is a signed token, which the shapes above replace.
- **Cut inside a character.** A plugin cuts at 2,000 UTF-16 code units even inside a
  character outside the Basic Multilingual Plane. The SDKs stop one character earlier.
- **Bound the wait at 2.5 seconds, 6 for a bug report it searches for.** A plugin's repository lookup
  that is not cached can end up to 1.5 s past either bound
  ([the pick](../features/integrations/claude-code.md#model-picked-pointers-for-a-bug-report)).
  The cause sentence is a second model call inside the same 6 seconds: when it runs
  the prompt waits for it too, and the server skips it when the pick left under 2.6 s
  of the search's deadline, so the bound does not move.
  The SDK call follows the Agent's timeout and retry policy.

## With a coding-agent plugin installed

The [Claude Code](../features/integrations/claude-code.md) and
[Codex](../features/integrations/codex.md) plugins can answer a prompt themselves: a
memory recall on the first prompt of a session and, where the Loom the session talks to
indexes the checkout's own repository, the code index's pointers on every prompt
([what a prompt gets](../features/integrations/claude-code.md#what-a-prompt-gets)). A
task prompt that already carries the block above, or records the pipeline read through
the SDK, would get the same content searched for and added a second time, and the
session would pay for both copies on every request.

Start that agent with one variable in its environment:

```bash
LOOM_PROMPT_CONTEXT=off claude -p "$(cat prompt.txt)"
```

The plugin then adds nothing to a prompt and sends its text to no lookup: no pointers
and no recall, whatever the install's other options say. Everything else the plugin
does is unchanged: the agent keeps Loom's tools, and the session is still captured.

- **An install only the pipeline uses** can set the option once:
  `claude plugin install clickhouse-loom@loom --config prompt_context=false`.
- **The session primer is separate.** At the start of a session the plugin adds a
  primer: the project's working-memory note, the profile and a few memories (with the
  prompt context off, the ones a search for the project finds). None of it answers the
  prompt.
  `LOOM_INJECT_CONTEXT=false` turns it off.
- **The repository's instruction file stays as it is.** Whether it holds Loom's block
  follows the install's
  `prompt_pack` option and whether the checkout's own repository is indexed
  ([the instruction block](../features/integrations/claude-code.md#the-instruction-block)),
  so turning the prompt context off changes neither the file nor what the plugin says
  about it. A checkout whose own repository is in an index that is ready holds no block unless
  `prompt_pack` is `off`: the pointer block the pipeline puts in the prompt says what to
  do with it, and the plugin asks for nothing more. Where a pipeline install sets
  `prompt_pack=off` in such a repository, the SessionStart line and the
  status check ask for the block, as they do with the prompt context on: leave
  `prompt_pack` at its default for the pipeline, which adds no lookup while the prompt
  context is off. The block names `loom_code_search` for code the agent's own
  search misses and for a task that names no file or symbol. It asks for no call before
  the agent's own lookup and does not tell the agent to edit the listed code.
- **The server's startup instructions are separate too.** The Codex plugin's MCP entry,
  and an entry wired by hand, get the server's general instructions. For a token with a
  default memory namespace they tell the agent to call `loom_context_pack` as the first
  step of each task, unless a Loom hook already put Loom's context in the session. With
  the prompt context and the primer off no hook did, so that agent is still told to
  fetch memory itself. Two things stop it: a line in the task prompt saying that Loom's
  context for the task is already in the prompt and `loom_context_pack` is not to be
  called, or an entry that lists the code tools alone
  (`toolset=coding&schema_profile=plugin&mode=code` on its URL; [MCP reference](../reference/mcp.md)),
  which has no memory tool and gets no such instruction. The Claude Code plugin's own
  entry gets one paragraph that asks for no first call.

## Send nothing when the index does not stand behind its answer

The method returns an empty string, the command prints nothing, and the agent gets its
task unchanged, when:

- the prompt is not a task to search for: under 12 characters, a slash command, a
  coding agent's own notice that a background command ended (a text that opens with
  `<task-notification>`), thanks or a greeting, a task over supplied text only ("Use only the provided source …"), a
  search for a literal string, a task about uncommitted work, a question about a change
  in history or about saved memory, or one of the three questions about a named
  definition. No request is sent for these;
- replacing the credentials leaves no text to search with, as in a prompt of more than
  about 120,000 characters that opens with a private-key block which has no end line.
  No request is sent;
- `abstain` is true;
- `retrieval_risk` is not `low`. The risk is the band of `retrieval_confidence` at the
  deployment's cut-offs (`LOOM_CODE_SEARCH_MEDIUM_RISK_FROM`, `LOOM_CODE_SEARCH_LOW_RISK_FROM`).
  A search whose vector leg did not run or failed reads `medium`, and a namespace
  nobody has [calibrated](repository-questions.md#calibrate-the-embedding-model) can
  read an answerable issue `medium` or `high`;
- the answer holds no place to edit.

`low` says the index probably holds code about the issue. It does not say the listed
places are the ones to change.

Treat a failed or timed-out request the same way: start the agent with no block.

## The request makes no text-generation call

For this request Loom makes one model call, the query embedding, and no
text-generation call. `retrieval_work.embedding_calls` in the `code.search` reply is `1`.

The embedding is made with the deployment's embedding model (`LOOM_EMBEDDING_MODEL`,
[models and keys](../getting-started/models-and-keys.md#what-works-without-provider-keys)).
The released Docker installation embeds with a local model on CPU, in the server
process. A source checkout's default is a keyless character-overlap embedder for
development. A deployment that configures a hosted embedding provider sends it the
query text. An embedding returns a vector; it generates no text. A repeated request
inside `LOOM_CODE_SEARCH_MEMO_TTL_S` is replayed from the stored answer and embeds
nothing.

`code.search` has stages that call a text-generation model or a reranker. All are off
by default, and the request keeps each one off whatever the deployment sets:

| Stage                                                      | Turned on by                                                  | The request            |
| ---------------------------------------------------------- | ------------------------------------------------------------- | ---------------------- |
| Query expansion: a model proposes identifiers              | `expand: true` in the request                                 | does not send `expand` |
| Hypothetical-answer leg: a model writes a passage to embed | `LOOM_CODE_SEARCH_HYDE_MODEL`                                 | `llm_legs: "none"`     |
| Concept expansion by a model                               | `LOOM_CODE_SEARCH_CONCEPT_EXPAND_MODEL` naming a model        | `llm_legs: "none"`     |
| Reranker over the fused results                            | `rerank` in the request, or `LOOM_CODE_SEARCH_RERANK_DEFAULT` | `rerank: "none"`       |
| Listwise pick: a model chooses among the ranked results    | `rerank: "builtin:pick"` and `LOOM_CODE_SEARCH_PICK_MODEL`    | `rerank: "none"`       |
| Cause sentence: a model states the cause of the bug        | a listwise pick that said `high`                              | `rerank: "none"`       |

To let a deployment's own settings apply, pass `server_defaults=True` in Python or
`serverDefaults: true` in TypeScript. The request then names neither `rerank` nor
`llm_legs`, and every block costs what the deployment configured for `code.search`: a
model call for the hypothetical-answer leg and an embedding of its passage, one for
concept expansion and one for the reranker. On the test deployment below, with all
three configured, one block makes three generation calls and two embedding calls where
the default request makes none and one. The pipeline waits for them.

One model call is outside the request's control. A deployment that exports scores to
Langfuse and sets `LOOM_RETRIEVAL_JUDGE_SAMPLE_RATE` above 0 has a model grade a sample
of searches after their replies are sent. The rate is 0 by default.
`LOOM_READS_LLM_FREE=true` turns it off, with every other text-generation step of a read
op, for the whole deployment.

`tests/unit/test_sdk_pointer_block.py` holds the claim: it runs the method against the
`code.search` op on a deployment with a hypothetical-answer model, a concept-expansion
model and a model reranker configured, and asserts no generation call and one embedding
call. The same request without `llm_legs` or `rerank` reaches the model there, and with
`server_defaults` it makes the three generation calls.

The coding-agent plugins' prompt hook sends the same two fields with its search, so a
prompt it searches starts no text-generation call either. The one exception is
[the pick](../features/integrations/claude-code.md#model-picked-pointers-for-a-bug-report):
for a prompt that reads as a bug report the hook asks for `rerank: "builtin:pick"`,
which is one model call on a deployment that sets `LOOM_CODE_SEARCH_PICK_MODEL`, a
second one for the cause sentence after a pick the model is confident of, and none
elsewhere.

## What it costs

- **One request per task, before the agent starts.** The pipeline waits for it. The time
  goes to the query embedding and the index reads. The Agent's timeout bounds it.
- **One embedding call.** A hosted embedding provider bills it; a local model spends
  server CPU.
- **The block's tokens on every model request of the session.** The block is part of
  the prompt, so the model reads its tokens again with each later request, at the price
  its provider charges for repeated prompt text.

## Limits

- The block names a place the fix needs for only part of real issues. An issue
  describes a symptom, and the code to change is not always the code the symptom's
  words match.
- A wrong block saves nothing. The agent searches as it would have, and the block's
  tokens are paid on every request.
- A small repository gains little: an agent finds the code there in a few searches.
- Definitions come from the languages the index parses into functions and classes
  ([language support](../features/code-index/overview.md#language-support)). Source the
  index reads as text is listed as line windows, with no name.
- This page quotes no measurement. Published measurements are on the
  [benchmark results](../benchmarks/results.md) page.

## Related

- [Code index overview](../features/code-index/overview.md): what the index holds and
  how to read an answer.
- [Code tools for model integrations](code-tools.md): the other way round, where the
  model chooses when to look code up.
- [Choose AI software factory tools](software-factory-tools.md): what each stage of a
  pipeline should produce.
