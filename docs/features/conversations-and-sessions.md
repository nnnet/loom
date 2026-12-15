---
description: Search recorded conversation turns and resume a coding agent’s work from a saved session brief.
seo:
  title: Agent session history and briefs
---

# Conversations and sessions

Loom keeps three kinds of session state, each in its own plane:

| Plane              | Holds                                                                      | Embedded, searched                                                          | Written by                                                                  |
| ------------------ | -------------------------------------------------------------------------- | --------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Conversation plane | The verbatim turns of a thread (`loom.conversations`)                      | User and assistant turns and compaction summaries, by `conversation.search` | `conversation.append`, the plugins' capture hooks, `loom ingest-transcript` |
| Session briefs     | The condensed, resumable state of one line of work (`loom.session_briefs`) | No                                                                          | `session.brief_save`, the coding plugins at compaction and session end      |
| Memory             | Durable facts extracted from what was said                                 | Yes, by `memory.search`                                                     | `memory.set`, `memory.set_from_messages`                                    |

Storing a turn does not create a memory; to turn a conversation into facts, post it to
[`memory.set_from_messages`](./memory/extraction.md). An owner can switch transcript recording off without losing
extracted memory, and a brief never competes with facts in recall.

## Conversations

### Recording is the owner's choice

`conversation.append` and `conversation.import` store a turn only when the namespace
has conversation logging on. The switch (`conversation_logging_enabled` on
`loom.namespaces`) is off by default and fails closed: a namespace with no row is not
recorded. It is turned on with `conversation.set_logging(enabled=true)` or the **Record
conversations** switch on the dashboard's Conversations page: by an admin of the namespace,
or by a writer in a namespace that is their own (a personal namespace, or one named after
them). A coding-agent plugin with `record_sessions` on turns it on once in such a
namespace, unless someone already set the switch. In a shared namespace the dashboard asks
an admin to confirm before recording starts, since every member can then read every
session.

When logging is off the call is accepted and nothing is kept: the response says
`stored: false, reason: "logging_disabled"`. A client cannot override the owner's choice.
The turns [`memory.set_from_messages`](./memory/extraction.md) reads are kept either way, as
evidence for the memories it writes, and [session search](#searching-past-sessions) finds
them by words.
`loom ingest-transcript` uses these two operations; what it prints when logging is off
is in [import chat history](../guides/import-chat-history.md#limits).
If the turn is removed while its embedding runs, append skips the late vector and
answers `stored: false, reason: "deleted"`.

### Writing turns

`conversation.append` takes `thread_id`, `role` (`user`, `assistant`, `system` or
`tool`), `content`, and optionally `msg_id`, `reasoning` (the model's reasoning kept in
its own column), `user_id`, `run_id`, `metadata` and `tokens`. The thread is created on
the first append; `conversation.create` only attaches a `title`, `metadata` or `run_id`
up front. `conversation.create` and `conversation.update` refuse thread `metadata` that
holds NaN, an infinity, a lone surrogate (half of a UTF-16 pair) or a value deeper than
1024 levels (the outer object is the first) with a 422 naming `metadata`: ClickHouse
cannot read such JSON. The titler leaves a thread whose stored metadata ClickHouse cannot
read untitled, so its `title_refused` mark never replaces the caller's keys.

- **Idempotent on `msg_id`.** A turn whose `(thread_id, msg_id)` already landed is not
  written again (`reason: "duplicate"`), and one deleted since is not written back
  (`stored: false, reason: "deleted"`). Without a `msg_id` the server derives one from
  a hash of the thread, role and content, so a client that re-logs a turn does not
  double the transcript.
- **User and assistant turns are embedded**, up to their first 2,048 characters,
  which the embedding row keeps: a re-embed starts from the text the vector was built
  from. Rows written by earlier builds keep 240 characters, and a re-embed works from
  those. `system` and `tool` turns stay in the transcript unindexed, except a
  compaction's summary.
- **The embed is fail-open.** A failed embed still stores the turn, with the error
  recorded on its embedding row. Search finds the turn by its words but not by meaning
  until a re-sent `conversation.import` of the same turn, within the namespace's
  retention, embeds it again; a re-sent `conversation.append` does not.
- **The reply says whether the turn is searchable by vector.** `indexed` is true when
  the turn holds a search vector after the call, written now or already there on a
  duplicate; a duplicate is judged on the stored turn, not the re-sent text. A stored
  turn without one names why in `not_indexed`: `embed_failed` (no vector under the
  current embedder: the embed raised or did not finish), `high_sensitivity` or `role`
  (a `system` or `tool` turn). A turn that is not stored is never `indexed`.
- **A turn that reads as high is not embedded.** A turn whose text holds a high shape (a
  pasted API key, a `password=` assignment, a card number, an SSN or a stated PIN) is
  stored as written but gets no embedding row, and its text is never sent to the embedder.
  `conversation.search` never returns it, by words or by meaning, and
  `conversation.threads` lists such a last turn with an empty excerpt (and a title that
  reads as high as empty); it checks the 240 characters its excerpt shows and
  1,024 past them. The titler never sends such a turn to its model. A thread whose
  first eight user and assistant turns all read as high, or whose generated
  title reads as high, stays untitled, marked `title_refused` in its metadata so the
  titler does not ask again; one with fewer such turns waits, unmarked, for a plain
  turn. New `metadata` from `conversation.update` or `conversation.create` replaces
  the mark, and the titler then asks once more and marks the thread again.
  `conversation.get` and `conversation.list` still serve the turn in its thread
  ([sensitivity](../architecture/security.md#sensitivity)).

### Saving single messages

A chat client can let a user save one message for later search without recording the
namespace's transcripts. `conversation.save_message` (writer) is that opt-in, and
`conversation.search_saved_messages` (viewer) is its search. A saved message is a
conversation row, never a document in the user's personal collection
([sharing](../architecture/sharing.md#saved-messages)).

Clients save messages only when every replica preserves saved state during
compaction. See the
[rolling-upgrade rules](../architecture/rolling-upgrades.md#the-rules).

They differ from `conversation.append` and `conversation.search` in six ways:

- **The Record conversations switch does not apply.** The save is stored even when the
  switch (or `conversation.set_logging`) has turned recording off, and saving does not turn
  recording on.
- **The message is flagged, not re-labelled.** The transcript row and its embedding row
  carry `is_saved` and `saved_at`, the time the user saved the message. A message the
  transcript already holds is flagged in place: its `run_id` and content stay as
  recorded.
- **The search is per user.** `conversation.search_saved_messages` returns only flagged
  messages owned by `user_id`, in the one namespace named. `conversation.search` ranks
  every recorded turn and fans out over the caller's namespaces by default.
- **The search is hybrid.** The vector leg embeds a message's first 2,048 characters;
  a BM25 leg reads its whole text, so an exact term (a ticket id, a table name) or a
  phrase deep in a long saved answer still ranks. `search_mode="hybrid"` (default) fuses
  the two by reciprocal rank, `semantic` and `lexical` run one leg, and `lexical_weight`
  (0–1) scales the BM25 leg. A hit's excerpt is centred on the matched terms. It is
  [session search](#searching-past-sessions) over the saved turns, so its word
  statistics are those of every turn the namespace holds.
- **A token pinned to one user works here.** An integration that serves many users through
  one credential mints it with `--read-scope own_user` (and `--read-user-id` for one
  user). The saved-message ops then act as that user only: a body naming another
  `user_id` is refused with 403, and every statement carries the token's user. An
  end-user token calls these ops with `namespace: "@me"`
  ([sharing](../architecture/sharing.md#saved-messages)). The conversation tables have no
  `session_id`, so an `own_session` token is refused.
  Every other conversation op (`append`, `get`, `list`, `search`, `threads`, ...) stays
  refused under such a token, because a thread mixes users and has no user axis to bound.
- **Ownership, deletion and role are checked on every save.** Saving a message stored
  under another `user_id` answers `indexed: false, reason: "owner_mismatch"`. A tombstoned
  message answers `reason: "deleted"`, and a stored system or tool turn, which is never
  embedded, answers `reason: "unsupported_role"`. A message whose text reads as high is
  never embedded either: it answers `reason: "high_sensitivity"`, and a new one is not
  stored. One an earlier build saved is never a vector or keyword hit of
  `conversation.search_saved_messages`, and `conversation.list_saved_messages` lists it
  with an empty excerpt (it checks the `conversation_search_excerpt_chars` characters it
  shows and 1,024 past them, as `conversation.threads` does).
  The checks also apply to a message that is already saved.

Save and unsave share a renewable thread lease with append embedding writes,
compaction retirement and thread deletion. Append and compaction finish provider
work before taking the lease.

The transcript row decides who owns a saved message. A save claims only rows that no
user owns or that the caller owns, in the mutation itself, so of two users saving one
unowned message the first claims it and the second is answered `owner_mismatch`. The
embedding row is flagged only after the transcript row reads back as the caller's.

A save can be retried safely. Two concurrent saves of a new message store one transcript
row: its insert carries a deduplication token derived from the message identity. Each
call re-reads the message and repairs what an interrupted or concurrent write left
behind: it writes a missing embedding row, embeds again when the last embed failed, and
flags any row still unflagged. A save whose embed fails stores the message saved and
answers `indexed: false, reason: "embed_failed"`; saving it again retries the embed. A
transcript append whose embedding lands after a concurrent save flags its own embedding
row.

`conversation.list_saved_messages` (viewer) pages through one user's saved messages with
no query, most recently saved first (`limit` up to 200, an opaque `cursor`, and an
optional `conversation_id`). Its `ts` is when the user saved the message, independent
of the transcript's message time. Rows written without a save timestamp use their
message timestamp. It is the first view of a "Saved" panel; the search
narrows it once the user types. `conversation.saved_status` (viewer) takes one
`conversation_id` and up to 500 `message_ids` and answers which of them this user has
saved, so a client draws every message's saved state when it opens a conversation in
one call.

`conversation.unsave_message` (writer) withdraws a saved message from its owner's
search. Where the namespace records transcripts, the turn stays in the transcript with
the flag cleared, because the owner chose to record it. Where it does not, the turn is
removed with a lightweight delete, because it existed only because of the save
(`removed: true`). The embedding keeps a tombstone so older versions cannot reappear.
A message
the caller's user never saved, or one another user saved, answers `found: false`; it
never says which. Unsaving is idempotent, and saving again restores the message. Erasure
by user removes saved messages with the rest of that user's conversation rows.

### Reading and searching

| Operation              | Role   | Does                                                                                                                                     |
| ---------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `conversation.threads` | viewer | Recent threads of a namespace, newest first (`window_days`, `limit`, `offset` up to 100,000; `agent="*"` for every agent).               |
| `conversation.get`     | viewer | One thread's metadata; `include_messages=true` pages its turns (`order="desc"` for the tail). With `ref`, the turns around a search hit. |
| `conversation.list`    | viewer | A thread's turns, cursor-paginated, optionally by `run_id`.                                                                              |
| `conversation.search`  | viewer | Finds turns by words, an exact phrase or meaning, within a time window, thread, run or role.                                             |
| `conversation.update`  | writer | Change a thread's `title`, `metadata` or `run_id`.                                                                                       |

### Searching past sessions

`conversation.search` finds past-session user and assistant turns from two sources: the
recorded conversations, and the turns `memory.set_from_messages` keeps as evidence
(`loom.memory_evidence`), which a namespace keeps with recording off too. A session found
in both is served from its recording alone. System and tool turns, and the documents an
extraction read, are never searched. It fans out over the caller's namespaces by default
(`namespace_scope="all_mine"`).

- **By words.** `search_mode="lexical"` ranks turns by Okapi BM25 over the whole turn, so
  an exact term (an error code, a ticket id, a table name) deep in a long turn still ranks.
  The query's rarest words, at most 16, narrow the read through the text index on the
  turn's lower-cased text: a turn holding any word that at most a fifth of the turns hold,
  or, when every word is that common, a turn holding all of them. Words shorter than three
  bytes do not rank; a query made only of those finds nothing.
- **By meaning.** `search_mode="semantic"` ranks the turn embeddings by cosine
  similarity and drops any below `LOOM_CONVERSATION_SEARCH_MIN_SIMILARITY` (0.30). Only
  recorded turns are embedded, so in a namespace that records nothing, search by words.
- **Both.** `search_mode="hybrid"` (default) fuses the two rankings by reciprocal rank. A
  turn both found is one hit, with `match: "both"`. When the embedder fails, the words
  ranking answers alone and `degraded` names it.
- **An exact phrase.** `phrase` (up to 200 characters) keeps only the turns that hold it,
  case-insensitive, its words in order with any whitespace between them, and word-bounded,
  so `reset` does not match `preset`. It applies in every mode. With `query`, the
  query's words narrow the turns holding the phrase as above and rank them; in
  `semantic` mode only the phrase narrows.
- **A time window.** `since` and `until` take an ISO date or time, UTC when no offset is
  given; a bare `until` date reads through that day's end. With no `query`, the turns
  are listed newest first (`order="recent"`, the default without a query).
- **Only your sessions.** `mine: true` keeps the sessions the caller wrote, in every
  namespace searched.
- **One repository.** `repo` (a repository id, with or without its `repo:` prefix) keeps
  the turns whose metadata names that repository: the kept turns of a capture tagged
  `repo:<id>`, as the coding plugins tag each capture from a checkout, and the recorded
  turns a client appended with `metadata.repo`. The embeddings carry no repository, so such
  a search reads by words alone.

A query needs one of `query`, `phrase`, `since`/`until` or `thread_id`. A turn several
agents logged, or several extraction windows kept, is one hit, and one session gives at
most two hits a page (any number inside a search of one `thread_id`), so a long session
cannot fill it. Each hit carries a `ref` (`session:<id>#<n>`, the turn's place in its
session: among its recorded turns, or among its kept turns by the first copy kept),
`said` (`user` or `assistant`), a recorded thread's `title`, `by` (who wrote the session
when it is not the caller), `match`, and an excerpt of
`LOOM_CONVERSATION_SEARCH_EXCERPT_CHARS` characters (200 by default) centred on the first
match. `namespace` is set only on a hit outside the addressed namespace. No hit returns
text that reads as high: each turn is checked whole. Read the turns around any hit with
`conversation.get {ref}` (below), and a whole recorded thread with `conversation.get` or
`conversation.list`, each of whose messages carries `by` (who wrote the turn when it is not
the caller), labelled as a hit's. A kept turn (`source: "evidence"`) belongs to no recorded
thread: read around it by its `ref`.

#### Reading around a hit

`conversation.get` with a hit's `ref` in place of `thread_id` returns the turn and `window`
turns on each side of it (3 by default, at most 20), in order, each with its own `ref`,
`said`, `ts`, `by` and `content`. The session is looked up in the addressed namespace, then
in the caller's other namespaces in the order search fans out over them, so a hit from a
team namespace opens from the caller's own; the answer's `namespace` names the one read and
`source` says whether its turns are recorded (`conversation`) or kept for extraction
(`evidence`). A session that has recorded rows is read from them, as search serves it. The
turns are numbered as search numbers them, every agent's included, and `msg_count` is the
session's highest number. Each turn is cut to `max_chars` characters (2,000 by default) and
marked `truncated` when it was longer.

The read applies the caller's reach in the namespace that holds the session: where only the
caller's own sessions are read, the window holds only the turns they wrote. A ref to a
session that does not exist, to a turn outside the caller's reach, to a deleted turn or to a
turn whose text reads as high answers `found: false` with no turns, the same answer for each.
A neighbour that is deleted, held or out of reach is left out, and the others keep their
numbers. A turn's number counts the session's turns as they are now: once retention removes
a session's oldest turns, an older ref points later in the session, so read a ref soon after
the search that gave it.

```json
{ "op": "conversation.get", "arguments": { "ref": "session:9f3c1a2b#41", "window": 3 } }
```

The word statistics come from `loom.session_term_freq`, which views fill as turns are
written: per namespace and month, the number of turns holding each term (keyed by the
term's hash, so the table holds no words), the turn count and their summed length. A
search reads only the months inside the namespace's retention window. When more turns
match the words than `LOOM_CONVERSATION_SEARCH_MAX_CANDIDATES` (50,000), only the newest
months are scored and the answer says `lexical_truncated: true`; narrow with `since`,
`until` or `thread_id`.

An empty answer says why in `empty_note`, the first cause that holds: a search by meaning
where nothing is recorded; nothing kept at all in the namespace (with the extraction worker
off, the server says so); a token that searches only the sessions it wrote itself in a
namespace its maker owns (`Only this token's sessions are searched in <ns>: it writes as
itself. A "My coding agent" token searches all of yours.`); a namespace where only the
caller's own sessions are read (`Only your own sessions are searched in <ns> (its recording
is off).`); otherwise no turn matched.

`context.pack` with `include_conversations: true` adds a `conversations` section of these
turns, by words alone and never from the request's own session. It shows only when one turn
holds two of the query's rare words, or one with `history_cue: true`, whose cue words
("why did we", "last time") are dropped from the query first. Every surface lists past
turns under one header, which names the call that reads around a turn. The Claude Code and
Codex plugins' prompt hook asks for the section only on a prompt with a history cue, with
`history_cue: true`, on at most three prompts a session
([past-session turns at the prompt](./integrations/claude-code.md#claude-does-not-call-loom-tools)).

The op is not listed on MCP; an agent calls it through `loom_op`
(`{"op": "conversation.search", "arguments": {"query": "ECONNRESET", "search_mode": "lexical"}}`),
and gets the conversation section of [`loom_search`](./unified-search.md). The steps for a
coding agent, and what a token narrowed below the namespace receives, are in
[search your past sessions](./integrations/claude-code.md#search-your-past-sessions).

`memory.recall` pages the kept turns alone, by words or by time, with a count of every
match. See [search and ask](./memory/search-and-ask.md#memoryrecall).

#### On the dashboard

The Conversations page searches the box by **Words** (`search_mode: "lexical"`), as an
**Exact phrase** (`phrase`, by words, cut after the last whole word within 200 characters)
or by **Meaning** (`search_mode: "semantic"`), and **Mine** keeps your own sessions in the
search (`mine`); the recent threads list every writer's. Meaning reads recorded sessions
only, in every namespace the search reaches; Words also finds the turns kept for memories.
Where the namespace's recording is off, a note beside the choice says so.

Each hit names who spoke: **You** for your own words, a teammate's name for theirs, and
**Assistant** for an assistant's turn, with the teammate's name in brackets in a teammate's
session (**Assistant (ben@example.com)**), so a teammate's words never read as yours. A hit
opens the ten turns on each side of it (`conversation.get` with its `ref`), its own turn
ringed, and the page's address carries the hit (`?ref=`), so a reload or a copied link opens
the same turns. A recorded session's hit also offers **Open the whole thread**, and **Delete
my session** shows where you may delete the session. A whole thread's replay names each
user turn the same way, whether it opens from a hit, the recent threads or a memory's source
conversation. A search that finds nothing prints the answer's `empty_note`, and one whose
older matches were left out says so.

### Compacting and deleting

- **`conversation.compact`** (writer, needs an LLM provider) summarises the oldest turns
  before the last `keep_recent` (default 10) that fit the summarizer's prompt, writes the
  summary as one embedded `system` turn whose `metadata.compacted_from` lists the
  summarised `msg_id`s, and tombstones the originals and their embeddings:
  `conversation.search` then finds the summary in their place. A turn another agent of the
  thread still holds live with the same text, as a turn search indexes, keeps its
  embedding (see delete below). A window of fewer than `min_to_compact` (default 4) new
  turns is left alone. An earlier summary counts toward neither `min_to_compact` nor
  `messages_summarized`. Summaries at the start of the window fold into the prompt from a
  separate allowance; one that doesn't fit what is left of it stays live, and one a failed
  run left (its turns all still live and in the window, at the first one's `ts`) is
  replaced unread. A summary further into the window takes prompt budget like any turn and
  is replaced with it. A turn that reads as high is left out of the window: it
  stays live and is never sent to the summarizer, so the summary, placed at the window's
  first turn, can come before it in the thread. A turn saved with
  `conversation.save_message` is never summarised or tombstoned either; it stays verbatim
  between the summary and the recent turns. A summary that cannot be embedded compacts
  nothing (`reason: "embed-failed"`), and neither does one that reads as high
  anyway (`reason: "summary-high-sensitivity"`), since it is never embedded. Unlike
  `embed-failed`, that refusal is not worth a retry: the window stays the same while its
  turns are live, so a retry pays for the same summarizer call and most likely gets the
  same summary. A window that holds only saved turns or turns that read as high
  answers `reason: "nothing-to-compact"`.
- **`conversation.delete`** deletes one session for good: every agent's recorded turns,
  its thread row, their embeddings and the turns kept for memory extraction. Memories
  learned from it stay. Name the session by `thread_id` or by a search hit's `ref`;
  `confirm_thread_id` must equal the session id.
  - **Who.** An admin of the namespace may delete any session. Any other writer may delete
    a session every row of which they wrote, as themselves or through a token they made
    that acts as them (the writer list of [session reach](../architecture/security.md)).
    A caller who wrote none of it gets 404, as for a missing session. One who wrote part
    of it gets 403: a session that holds another writer's turns, or turns from before
    Loom recorded writers, needs an admin.
  - **How.** The delete runs a [session erasure](./memory/retention-and-erasure.md#one-session)
    before it answers, and names it (`erasure_id`, `status`). One that has not finished
    (`in_progress`, `failed`) is retried by the recovery worker, and `erasure.status`
    follows it. A second delete of the same session while its erasure runs answers that
    erasure. A person may have three session deletes unfinished; a fourth answers 503 with
    `retry_after_s` 60.
  - **Dashboard.** The Conversations page offers **Delete my session** on a search hit, in
    the turns around a hit and in the thread view when the server says the caller may delete
    that session (the hit's or `conversation.get`'s `deletable`).

  For a person's or a namespace's data everywhere, use
  [`erasure.request`](./memory/retention-and-erasure.md).

Tombstoned turns are filtered from every read but `erasure.export`, which returns them
unless asked with `include_tombstoned: false`. They are removed from disk only if the
operator set a table TTL (`LOOM_RETENTION_CONVERSATIONS_DAYS`, 0 = keep forever). That
TTL covers `loom.conversations` only: a turn's embedding row, which keeps up to 2,048
characters of its text, has no TTL. Once its message has expired, an erasure deletes
it, the `session` erasure that `conversation.delete` runs included.
`erasure.export` does not return embedding rows, so the excerpt of a turn the TTL
expired is erased with the subject but is not in their export.

### Thread titles

The `conversation_titler` worker gives untitled threads (built by appends with no
`conversation.create`) a short LLM-written title, which the dashboard's Conversations
page leads with. It covers namespaces that record conversations, threads active in the
last `LOOM_CONVERSATION_TITLER_WINDOW_HOURS` (168) with at least
`LOOM_CONVERSATION_TITLER_MIN_TURNS` (4) turns, at most
`LOOM_CONVERSATION_TITLER_MAX_THREADS_PER_PASS` (10) per pass. It is on by default
(`LOOM_CONVERSATION_TITLER_ENABLED`) and does nothing with the fake LLM.

## Capturing sessions from clients

| Client             | How turns reach Loom                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Claude Code plugin | The Stop hook (`hooks/loom-conversation.mjs`) appends each new turn from the session transcript, `msg_id` = the transcript uuid; `LOOM_CAPTURE_CONVERSATIONS=false` turns it off. In a checkout with a remote each turn carries `metadata.repo`, the id of the session's `repo:<id>` tag, which `repo` searches by. It caches the namespace's recording verdict and skips appends while recording is off. |
| Codex plugin       | The same capture, see [Codex](./integrations/codex.md).                                                                                                                                                                                                                                                                                                                                                   |
| Cursor             | `integrations/cursor/cursor-session-hook.sh`, run by Cursor's after-conversation hook, hands the transcript to `loom ingest-transcript`.                                                                                                                                                                                                                                                                  |
| Other agents       | `integrations/generic/ingest.sh` on the exported transcript.                                                                                                                                                                                                                                                                                                                                              |
| Any MCP client     | The default `core` listing does not carry `conversation.append`, and nothing there prompts the model to log turns: capture with a transcript hook, or mount `?toolset=all`, which lists `loom_conversation_append`.                                                                                                                                                                                       |
| Your own code      | `conversation.append`, or the Python SDK's `Session`, below.                                                                                                                                                                                                                                                                                                                                              |

`loom ingest-transcript --namespace NS --file session.md` reads a Markdown file with
alternating `# user` / `# assistant` sections, or a JSON array of `{role, content}`,
and appends each turn (`--dry-run` counts them; `--thread-id` sets a stable id). The
same command imports a Claude or ChatGPT `.zip` export, and the sessions Claude Code,
Codex, Gemini CLI, opencode, GitHub Copilot (VS Code chat and Copilot CLI) and Cursor (the
IDE and cursor-agent) keep on this machine with the times they recorded, leaving out the
turns a person kept off the record. A session import lists what it would send unless
given `--apply`, and `--undo <batch>` removes what one run wrote. It skips a Claude Code
or Codex session the plugin already recorded in the namespace. With `--extract` it also
queues extraction of Claude Code, Codex and Cursor sessions in the plugins' windows, the
memories stored with `source_class` `imported`, on a server with
`LOOM_MEMORY_EXTRACT_DECLARED_SOURCE_CLASS` on.
Logging has to be on or the turns are not stored. The steps, the re-run that skips
stored turns, and the 30-day thread list are in
[import chat history](../guides/import-chat-history.md).

The plugins also hand the session's turns to `memory.set_from_messages(defer=true)` in
windows of up to 200: before a compaction, at a Stop once 40 turns follow the last window
or once two do and it is 30 minutes old, and at the session's end. Facts are extracted
whether or not the transcript is recorded (a window with under 40 bytes of user and
assistant text is not sent). The plugins record tool actions as
episodic observations through `observe.record` / `observe.crystallize` (see
[extraction](./memory/extraction.md)). The hook-by-hook wiring is in
[Claude Code](./integrations/claude-code.md).

## Session briefs

A session brief is the resumable state of one line of work: goal, status, decisions, dead ends, what is done, open
questions, next steps, key files, constraints and pointers. It is read after a compaction, the next day, in another
client or by a teammate. It is never embedded or returned by `memory.search`. Any agent that can read the namespace
can resume it.

| Operation              | Role   | Does                                                                                                                   |
| ---------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------- |
| `session.brief_save`   | writer | Revise (or start) a brief from `events` (what happened since the last save), from `sections` the agent wrote, or both. |
| `session.brief_get`    | viewer | Load a brief by `brief_key`, else the newest one a session wrote (`from_session`), else the newest for a `project`.    |
| `session.brief_list`   | viewer | The namespace's briefs, newest first, one line each (`mine_only` for the caller's).                                    |
| `session.brief_delete` | writer | Delete a brief when its writer asks for it to be forgotten.                                                            |

**Addressing.** An empty `brief_key` becomes `auto/<project>/<branch>`, so every session
on the same line of work revises the same brief, or `session/<session_id>` when neither
is known. Keys match `^[A-Za-z0-9][A-Za-z0-9_.:/@+-]{0,159}$`. A token bounded to one
user (or session) stores its briefs as `~<user>~<key>` (or `~<user>~<session>~<key>`) and
sees them as `<key>`; a namespace-wide token lists them with that prefix and can get or
delete them by it. An owner-scoped token uses its short key for ordinary reads and writes
and can use its own stored key when reading a handoff snapshot.

**Revising.** A save with `events` (kinds `user`, `assistant`, `edit`, `command`,
`error`, `read`, `search`, `tool`, `note`, `summary`; up to 4,000 per call) is condensed
server-side. With `LOOM_SESSION_BRIEF_LLM` on (default) the model named by
`LOOM_SESSION_BRIEF_LLM_MODEL` revises the brief once per window of
`LOOM_SESSION_BRIEF_WINDOW_CHARS` characters, at most `LOOM_SESSION_BRIEF_MAX_WINDOWS`
windows per save; without that model's key the deployment's LLM writes it, and with no
LLM the deterministic builder writes goal, status, files, errors and pointers (no
decisions or dead ends). `author` in the response says `llm`, `deterministic` or
`model` (the calling agent wrote the sections). Under an operator's
[extraction policy](memory/extraction.md#operator-extraction-policy) the builder never
runs and no client summary is taken from the events. Under the policy, a window whose
model call failed is skipped while the rest are revised, and a save of events alone with
no model to call (none configured, `use_llm: false`, or the org's model calls switched
off before its first window was revised) writes nothing and answers `changed: false`,
`reason: "not-revised"`; an org switched off after some windows were revised keeps those
windows and revises no more. Under the policy, a save of events alone whose every model
call failed, was held by an unread switch or did not parse is refused with 503 for the
client to send again. A save that also carries the agent's `sections` writes them over
the brief as it was in both cases, and takes nothing from the events.
State sections are replaced on each revision, except constraints and pointers, which
merge into the stored ones newest first, and files, which a revision from events merges
the same way; decisions, dead ends and done items accumulate. Every revision is kept in
`loom.session_brief_revisions`; `revision=N` on `brief_get` reads one. A save that
repeats the previous save's session and `event_cursor` is a retry and writes nothing;
`if_revision` refuses a save (409) when the stored revision is another one.

**A run's summary.** A save that names a `run_id` adds the done items and dead ends it
added to the brief to that run's change summary, unless `run.complete` sent the summary
([change summary and requirements](runs.md#change-summary-and-requirements)). Over MCP
the session's own run is never stamped into a save, so a save that names no run fills
none.

**Restoring is the person's choice.** The coding plugins save briefs at compaction and
session end with zero model tokens on the client, and the session-start primer names
the saved briefs only with `LOOM_SESSION_BRIEF_PRIMER=on`. Loading one happens when the
person asks, through the `loom-session` skill or the briefs section of the dashboard's
Conversations page.
`brief_get(full=true)` appends the client's own last compaction summary verbatim below
the brief. Briefs never load on their own: only the person knows which line of work they are resuming.

### Hand off a revision

On the Conversations page, open a session brief, select the revision, and
choose **Copy handoff link**. The link identifies one saved revision and its
Git commit. Paste it into a pull request or issue. A teammate with viewer
access to the namespace can open the brief, read what was tried and what to
do next, and choose **Copy restore prompt** to continue in a coding agent.
The plugins read the link through the configured Loom server and use the
recipient's credentials.

The handoff includes the latest verification result recorded in the brief.
The plugin records whether the sender had uncommitted changes and whether
the saved commit appeared in local remote-tracking refs. Those refs can
lag the remote. Commit and push changes a teammate needs before sharing.
The link still selects its original revision after later saves. Deleting
the brief makes its handoff links unavailable.

## Example

The Python SDK's `Session` binds these ops to one `(user, session)` scope: `append`
writes turns to the transcript and, every `flush_every` turns, to
`memory.set_from_messages`; `resume` is `context.pack` for the scope plus the transcript
tail.

```python
from loom import Agent

async with Agent("dev", "local", "support-bot", base_url="http://localhost:7777") as bot:
    s = bot.session("thread-42", user_id="u1")
    resumed = await s.resume(query="resume the billing migration")
    await s.append(
        {"role": "user", "content": "We moved invoices to the new ledger."},
        {"role": "assistant", "content": "Noted; I'll update the export job."},
    )
    print(s.transcript_stored)  # False when the namespace does not record
    await s.close()  # flushes the buffered turns to extraction

    await bot.briefs.save(
        project="billing",
        branch="ledger-move",
        sections={
            "goal": "Move invoices to the new ledger",
            "next_steps": ["Update the export job"],
        },
    )
```

Extraction on `close()` needs a real LLM provider to find facts; with the stock fake
provider the turns are still recorded.

## Settings

| Setting                                                                     | Effect                                                                                                                                                                    |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_CONVERSATION_SEARCH_MIN_SIMILARITY`                                   | The cosine floor of `conversation.search` ([Knowledge → Conversations](../reference/configuration.md#conversations)).                                                     |
| `LOOM_CONVERSATION_SEARCH_EXCERPT_CHARS`                                    | How much of a turn a search hit or a saved-message listing shows, live ([Knowledge → Conversations](../reference/configuration.md#conversations)).                        |
| `LOOM_CONVERSATION_SEARCH_MAX_CANDIDATES`                                   | The most turns the words ranking scores before it reads only the newest months, live ([Knowledge → Conversations](../reference/configuration.md#conversations)).          |
| `LOOM_CONVERSATION_TITLER_*`                                                | The titler worker's switch, cadence, window and per-pass cap ([Knowledge → Conversations](../reference/configuration.md#conversations)).                                  |
| `LOOM_RETENTION_CONVERSATIONS_DAYS`, `LOOM_TIERING_CONVERSATIONS_WARM_DAYS` | Opt-in TTL and warm-volume move for transcripts ([Retention](../reference/configuration.md#retention), [storage tiering](../reference/configuration.md#storage-tiering)). |
| `LOOM_SESSION_BRIEF_LLM`, `…_LLM_MODEL`, `…_WINDOW_CHARS`, `…_MAX_WINDOWS`  | How briefs are condensed ([Context](../reference/configuration.md#context)).                                                                                              |
| `LOOM_MCP_SESSION_RUN_IDLE_SECONDS`                                         | Closes an MCP session's implicit run after this long without a call ([Mcp](../reference/configuration.md#mcp)).                                                           |

## Limits

- **"I appended but nothing is there."** Recording is off for the namespace; the append
  answered `stored: false`. Turn it on with `conversation.set_logging`.
- **Transcripts are not mined.** Recorded turns never become memories on their own.
- **Word statistics count inserts.** A deleted turn still counts toward its terms'
  document frequency until `loom lexical-stats-rebuild --org <org> --namespace <ns>`
  rebuilds the namespace from its live turns.
- **Briefs are bounded.** A rendered brief stays under about 12,000 characters; each
  list section has a cap (for example 20 decisions, 12 dead ends, 8 next steps), so old
  items fall off.
- **A brief is not a lock.** Two sessions on the same branch revise the same brief.
  `if_revision` refuses a save when another save has landed since its read, but two
  saves that read the same revision at the same moment both store the next revision,
  and one replaces the other.

## Related

- [Import chat history](../guides/import-chat-history.md): an export or a local session
  file onto this plane.
- [Extraction](./memory/extraction.md) — turning a transcript into memories.
- [Working memory and profiles](./memory/working-memory-and-profiles.md) — the "where
  was I" scratchpad block the plugins also write.
- [Runs](./runs.md) — the run ledger a session's writes and observations join.
- [Unified search](./unified-search.md) — the conversation section of `loom_search`.
- [Trace and resume](../guides/trace-and-resume.md) — resuming a long run.
- [Memory architecture](../architecture/memory-architecture.md) — the conversation and
  brief tables from the inside.
