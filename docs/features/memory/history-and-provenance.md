---
description: Read earlier versions of a memory, see who wrote each version, and trace extracted facts to the turns that support them.
seo:
  title: Agent memory history and provenance
---

# History and provenance

Every write to memory makes a new version; nothing is edited in place. Versions are kept
in an append-only mirror, so a fact's history survives background merges. Each row
records who wrote it and how it entered memory, derived rows record their sources, and a
person can attest that a row is true. How the version mirror works is in
[memory architecture](../../architecture/memory-architecture.md).

![A memory's provenance and version history in the dashboard](../../images/dashboard-memory-detail.png)

## Operations

### Using retrieved guidance

On a maintained result, `use_guidance.next_step` tells the reader what it can do with
the served revision. `reasons` lists every applicable reason in precedence order.
Inspect `source_class`, `lifecycle`, `review`, `freshness.source`, `freshness.code`
and `dispute` for the underlying facts. The first applicable rule selects the step.

| Evidence                                                                                             | Next step              |
| ---------------------------------------------------------------------------------------------------- | ---------------------- |
| Diagnostic-only lifecycle, including a quarantined procedure                                         | `inspect_only`         |
| Visible unresolved dispute                                                                           | `clarify_dispute`      |
| Changed or missing source, a source that is not syncing, or changed, unresolved or missing code      | `recheck_source`       |
| Pending review or an attestation covering different content                                          | `obtain_review`        |
| Unavailable required evidence, or a candidate procedure                                              | `validate_lead`        |
| Eligible current content with a matching human attestation and applicable freshness checks satisfied | `follow_if_applicable` |
| Other served claims, including authored claims without review and process-verified claims            | `validate_lead`        |

A memory nobody decided (`stage=undecided`, see
[stage and speaker](extraction.md#stage-and-speaker)) adds `stage_undecided` after the
rules' reasons. It changes no step: the label a printed line carries says the memory is
no rule, and the reader asks the user before acting on it.

A person or process attests to a content hash. A missing hash gives `unknown`;
a successful read showing no verifier gives `none`. Freshness measures the source
or code the claim describes. A fresh link alone leaves an unreviewed claim a lead.
A reported conflict calls for investigation. When dispute evidence is unavailable,
`dispute` is `unknown`. Optional unknown dispute coverage appears in the reasons.

A document hit's lifecycle and review are not read. Its `freshness.source` says whether
the document's source is syncing, from the sync state `knowledge.search` reads for the
hit's [`synced_from`](../knowledge.md#searching). A hit of `knowledge.search`, a hit of
the knowledge section of `search.query`, a knowledge item of `context.pack` and a
knowledge entry of `memory.stack` carry the same value:

| Document hit                                                                                            | `freshness.source`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A writer's own document (`asserted`)                                                                    | `not_applicable`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| A copy an assigned source's worker uploaded                                                             | `not_syncing` when the source waits for a person (`needs_reconnect`, `blocked`, `revoked`), its last turn failed, or no turn verified it for more than a day. `unchanged` when its last turn ended `ok` or `importing` and verified it within the day. `unknown` when no verified turn was read, or its status is one the build does not know. A source that lists its container whole once per full interval (`selection: listed`, `changed_since: false`) reads `not_syncing` from a day after its last verified turn until its next turn ends without an error: at the default full interval of one day, from when that turn is due until it ends. |
| A copy an MCP worker source keeps                                                                       | `unchanged` when a turn read that resource's text and the copy matched it within the day, `not_syncing` when that is more than a day old, `unknown` when the state records no such read. The source's status is not read. A `snapshot` source reads a resource's text once, and again only on a refresh request, so its copy reads `not_syncing` from a day after that read.                                                                                                                                                                                                                                                                          |
| Any other imported document, a document of class `derived` or `external`, or one with no recorded class | `unknown`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| A copy whose sync state could not be read                                                               | `unknown`; the read answers and `degraded` lists `knowledge: synced_at_unread`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

`not_syncing` gives `next_step: recheck_source` with the reason `source_recheck_needed`:
the copy may be behind its source. `unchanged` adds the reason `source_unchanged` and
leaves the step to the hit's other facts. `knowledge.search`, the knowledge section of
`search.query`, the knowledge items of `context.pack` and the knowledge entries of
`memory.stack` serve the value. The pack and the stack read it for the passages they
hold: the documents at the addresses of the passages that may be a copy in one read,
then the sync state of those copies' sources, and nothing when no passage is a copy. The
value is derived on each read and stored nowhere.

A `memory.search` hit that is a definition says whether another live definition of its
namespace holds one of its names with different text. The hit must be a whole
`definition` row under a `definition/` key in the namespace the search addresses, and
governed, shared or saved for the whole namespace. Its `dispute` reads:

- `unresolved`: another definition of the name says something else and nothing
  separates the two. `next_step` is `clarify_dispute`.
- `none`: no other definition holds its names with different text, or each one that
  does applies to another team, product or period or was recorded as applying too.
- `unknown`: the comparison was not made or could not prove the answer.

When another definition holds one of its names with different text, the hit also
carries `use_guidance.definition_dispute`:

| Field        | Holds                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `state`      | `suspected`, `alternatives`, `allowed` or `confirmed`, as [`memory.definitions.disputes`](../../concepts/identities-and-namespaces.md#definitions-that-differ) reads it. A definition in several disputes carries the worst of their states.                                                                                                                                                                                                           |
| `names`      | The names in dispute, folded and sorted, at most eight.                                                                                                                                                                                                                                                                                                                                                                                                |
| `applies_to` | What the served definition declares it applies to: its team, product, period (`effective_from`, `effective_to`) and `note`.                                                                                                                                                                                                                                                                                                                            |
| `others`     | At most three other definitions, by key: `memory_key`, `memory_id`, `version`, `content_sha256` (the hash `memory.promote` and `conflicts.resolve` take as an approved hash), `actor` (who wrote it), `term`, `applies_to` and `body`, cut at 600 characters and null when it is not text or when a search that keeps [reviewed rows only](search-and-ask.md#reviewed-rows-only) finds that no person other than its writer attested its current text. |
| `incomplete` | True when more than three other definitions hold the names, a body was cut or left out (a response carries at most twenty, and a search that keeps reviewed rows only carries none that only its writer attested), the namespace holds more definitions than were compared, or a definition changed while it was read.                                                                                                                                 |

The object prefers no definition: a later date does not make one replace another. Each
definition listed in `others` is recorded as a row the read served. A hit reads
`unknown`, with no object, when it is not such a definition (a definition saved for
one agent, user or session, a hit of another namespace, a chunk), on a search with
`as_of` or a replayed page, for a token bounded to one user or session, when the
revision served is no longer the one that was compared, when the namespace holds more
definitions than one read compares and the hit is in no dispute found, and when the
comparison failed or took longer than 0.2 seconds. The response's `degraded` then names
`dispute_mark_unread`. A hit served with another body than its guidance was built on
carries no `use_guidance`.

The comparison locates the definitions saved for the whole namespace, up to
`memory_shared_definitions_max` of them, by key, id and version, with whether each is
redacted, at every search: about 38 KiB at 500 definitions of 4 KB. A server process
keeps the names it read for them, and reads them again only for a namespace one of whose
definitions was written or redacted since: about 2.1 MiB at that size. Where ClickHouse
is the memory authority it keeps the definitions it compared the same way; under the
[Postgres authority](../../architecture/storage-authority.md) it reads them from Postgres
at every search. A process keeps these for 256 namespaces, in memory only, so a restart
or another process reads them once. The pairs recorded as applying together are read at
every search. Searches of one namespace that run at once in one server process share
the first read. On a server too busy to finish the comparison in its 0.2 seconds the hit
reads `unknown`, never `none`.
`pytest tests/integration/test_dispute_mark_search.py -m slow -s` prints, at that size
and at one, two, five and fifty searches at once, how many hits read `unknown` and the
time of each statement.

The object travels with the search's hit. `memory.ask` returns the hits in `results`,
`search.query` returns them in its memory section, and `context.pack` lists the guidance
of each hit it printed in `use_guidance`, so all three carry the object. A read that
builds its guidance from the rows it read and not from a search (`memory.stack`,
`memory.for_file`, `procedure.match`, `knowledge.search`) carries none, and a definition
reads `unknown` there.

Hosts can validate leads against other sources and follow applicable instructions
under their own policy. They choose the answer's audience before retrieval and enforce
the permitted actions. Guidance adds no model call and changes neither publication nor
procedure matching. Older servers and results without a maintained revision may omit
the field.

| Operation            | Role   | Answers                                                                                                    |
| -------------------- | ------ | ---------------------------------------------------------------------------------------------------------- |
| `memory.history`     | viewer | Every version of a key, newest first, including tombstoned and redacted versions.                          |
| `memory.changes`     | viewer | The keys that changed between two record times, with the kind of each change and no text.                  |
| `memory.provenance`  | viewer | Where the live row came from: source trace, writer, source class, the conversation it was extracted from.  |
| `memory.evidence`    | viewer | The source turns a fact was extracted from, with the supporting span and how each link was made.           |
| `memory.backlinks`   | viewer | What points at a row: versions, digests, typed links in and out, evidence count, entity neighbours.        |
| `memory.lineage`     | viewer | The promotion trail of a shared memory: who promoted it, from which rows, through which review.            |
| `memory.verify`      | writer | Attest that a row is true as the signed-in person or service account, or revoke the attestation.           |
| `decision.review`    | viewer | Confirm a decision as written, or withdraw your own confirmation; who may confirm is decided per decision. |
| `memory.redact`      | admin  | Scrub the value of one historical version, keeping the row and its audit entry.                            |
| `namespace.rollback` | admin  | Return every memory head in a namespace to its version at a point in time.                                 |
| `namespace.snapshot` | admin  | Export a namespace's curated state as a JSON payload.                                                      |
| `namespace.restore`  | viewer | Import a snapshot into a fresh namespace, or an existing one the caller administers; never a collection.   |

`namespace.snapshot` and `namespace.restore` are not MCP tools. Field lists are in the
operations reference under [memory](../../reference/operations.md#memory) and
[namespace](../../reference/operations.md#namespace).

## Versions: `memory.history`

`loom.memory` holds current state and is read with `FINAL`, so a merge keeps only the
newest version of each row. `loom.memory_versions` is an append-only mirror filled by a
materialized view on every insert; it is the history that `memory.history`,
`memory.redact` and `namespace.rollback` read.

A history row carries `version` (the write's nanosecond epoch), `written_at`, `value`,
`confidence`, `pinned`, `expires_at`, `tombstoned_at`, `redacted_at`,
`redaction_reason`, `content_sha256`, `agent`, `actor` and `source_class`. `created_at`
is the row's first write and repeats on every version. `agent="*"` spans every writer of
the key. `content_sha256` is the hash of the value the version serves: the hash
`memory.get` answers for it as the head, which `if_match_sha256` and a required suite's
results take. Under the ClickHouse authority an object's stored text can hold a null
member, an empty object, a whole float or a dotted key that the served value drops or
renders otherwise, so the hash of that text can differ. Under the Postgres authority a
head serves its stored text. A history row's `value` is the stored text, so for such an
object under ClickHouse `content_sha256` is not the hash of `value`.

A version whose `status` is `rejected` carries `rejection_reason`: the reason
`memory.reject` was called with, or the one stored for a rejected proposal, which is
the reason `memory.proposal_decide` was given, `proposal rejected` when it was given
none, or `owner policy:` and the policy for a proposal the namespace's
`proposal_policy` rejected. Whoever can read the key's history can read it. It is null
on a version that is not rejected, on one `memory.reject` rejected with no reason, on
one `memory.update_by_id` wrote with a `value`, changed or not, and on one
`loom import-clickgap` wrote with other text over a rejected lesson. A caller's reason can
quote the value it rejected, so [`memory.redact`](#scrubbing-history-memoryredact) clears
the stored reason of each version it scrubs, and the history returns a reason only where
it returns the version's text: a redacted or anonymized version and one with
`withheld: "refused"` carry null.

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="auditor") as agent:
    for v in await agent.memory.history("customer/4812/plan", agent_id="*"):
        print(v["written_at"], v["actor"], v["source_class"], v["value"])
```

Each row also says what the revision meant in time. `valid_from` is when its content
starts to hold, and `valid_basis` says where that time came from: the stated start, the
time the text anchors to, or the key's first write. A revision with no stated start
whose anchor and first write fall on or after its end held from an unknown time:
`valid_from` is null, and `valid_basis` says where it would have come from. `valid_to`
is the stated end.
`retired_at` is when the retirement a revision records took effect, null on a delete
and on a later write of a retired key, and `amend` marks a correction bounded to its own span. `held_for` is the record-time period the revision stood for:
`start` is when it was recorded and `end` is when the next listed revision was, null
for the newest.

`since` and `until` keep the revisions recorded after `since` and at or before `until`.
`next_cursor` is present while older revisions remain: send it back as `cursor` with the
same identity, key, `since` and `until`. A page may hold fewer rows than `limit`. A
server that does not read these three fields names them in `ignored_args` and answers
the newest revisions; the Python client raises on that answer.

```python
    page = await agent.memory.history("customer/4812/plan", agent_id="*", since=last_week)
    while page.next_cursor:
        page = await agent.memory.history(
            "customer/4812/plan", agent_id="*", since=last_week, cursor=page.next_cursor
        )
```

`loom history versions <key> --namespace <ns>` prints one line a revision with the
period it stood for and, for a rejected revision, `rejection reason:` and the reason on
the same line; `--json` prints the answer with `rejection_reason`. `--diff A B` reads
the two versions and prints who wrote each and a unified diff of their texts, or says
which side is redacted or withheld. In the dashboard, a memory's **History** shows the
reason under a rejected version. Tick **Compare** on two versions there: each is read
by its version, and the drawer shows who wrote each, when, its source and the period it
stood for, then the difference of the two texts, or why a side has none.

A tombstone is a version too, so a delete shows in history. `memory.restore` can
reverse an automatic tombstone within 14 days when no permanent refusal exists.

`memory.history` lists a revision, a delete aside, only where a read of that version
would serve it or answer with its marker, and returns its text only where that read
would. A key with no row today, a key an unfinished erasure may reach, a key
past the namespace's retention window and a key labelled `high` in any version whose
row is past its expiry list no revisions. Neither does a key whose newest write has not
reached the version history yet: a read of one of its versions answers `pending` until
it has. A key deleted and written again lists no revision of the earlier life once the
retention window has removed that life. Every revision of a key an expiry anonymized is
listed as its redaction marker, with no text or hash. A revision whose text matches a
deletion is listed with `withheld: "refused"` and no text.

To read one key as it was at an earlier time, send `known_as_of` or `as_of` on
`memory.get`, `memory.get_by_id` or `memory.bulk_get` ([past-time reads](./past-time-reads.md)).
To search what was recorded at another time, send the same fields on `memory.search`,
`search.query` or `memory.ask` ([search and ask](./past-time-reads.md#search-and-ask)).

### Bringing an earlier version back

An earlier version comes back as a new version on top of the current one. No version is
removed or rewritten: the history then holds the text that was wrong, the versions
around it and the restore. It takes two calls: read the versions, then revise the row by
its id with the chosen `value` and the newest version's `content_sha256` as
`if_match_sha256`. A row written with a `char_limit` takes a third: a version does not
carry the cap, so `memory.get` reads it and the revision passes it back.

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="auditor") as agent:
    versions = await agent.memory.history("customer/4812/plan", agent_id="*")
    head, earlier = versions[0], versions[2]
    # Needed only for a row written with a char_limit.
    row = await agent.memory.get("customer/4812/plan", agent_id=head["agent"])
    await agent.memory.update_by_id(
        head["memory_id"],
        earlier["value"],
        if_match_sha256=head["content_sha256"],
        char_limit=row.get("char_limit"),
    )
```

`memory.update_by_id` changes the value alone: the row keeps its tags, pin, files and
expiry. It writes `char_limit` as the call gives it, so a revision that leaves it out
removes the row's cap. The write is refused where any revision is:

- a row that changed since the read answers 409 `PRECONDITION_FAILED` and writes nothing;
- a `read_only` lock answers 423 `LOCKED`, and an expired row 409 `EXPIRED`;
- a row deleted since the read answers `updated: false`, and so does an id that two
  namespaces the caller can write both hold (a namespace restored from a snapshot keeps
  the memory ids): `memory.update` revises that row by its key.

A redacted version holds no value to bring back. A namespace's guide is restored the same
way: read the earlier revision with `namespace.guide_get` and its `revision`, then save
its `content` with `namespace.guide_set` and the current revision as `expected_revision`
([a namespace's guide](../namespaces-and-sharing.md#a-namespaces-guide)). The dashboard
makes both pairs of calls from a memory's and a guide's **History**
([the pages](../dashboard.md#the-pages)).

Typed records keep a version history too. `memory.record.query` with `known_as_of` returns
the records a schema held at a record time, and with `as_of` the record that applied at a
world time ([typed records and definitions](past-time-reads.md#typed-records-and-definitions)).

## What changed between two times: `memory.changes`

`memory.changes` lists the keys of a namespace whose newest version at `until` differs
from the one at `since`. Both are record times: `since` is exclusive, `until` is
inclusive and is the time of the read when it is not sent. `agent`, `user_id` and
`session_id` keep the list to one agent, user or session; without them, or with `*`,
it holds every key the token may read. A generated client sends its own agent unless
the call names one, so it passes `agent: "*"` for the whole namespace. A key whose only event in the window is its expiry has no
version there and is not listed.

Each entry names the key and its identity, the `kind` of the change, the versions
before and after with the time each was recorded, `changed_at`, the `actor`,
`source_class` and `source_trace` of the after version, `text_changed` and
`versions_in_window`. No entry carries a text: read the two versions with `memory.get`
and `version`, which applies that read's guards. The kind is the first of these that
holds, where in force means the status is `active` or `conflicted`:

| Kind       | When                                                                           |
| ---------- | ------------------------------------------------------------------------------ |
| `deleted`  | The newest version at `until` is a delete.                                     |
| `added`    | The key had no version at `since`.                                             |
| `restored` | In force at `until`, and deleted at `since` or at some time inside the window. |
| `added`    | In force at `until` and not at `since`.                                        |
| `retired`  | In force at `since` and not at `until`.                                        |
| `revised`  | Any other change.                                                              |

`counts` holds the number of changed keys of each of the five kinds over the whole
window. It is the same on every page, and neither `kinds` nor `limit` narrows it.
Under a retention window each page counts again, without the keys that have passed
their deadline since the page before: no later page lists them.
`kinds` keeps the entries to those kinds. Entries are in key order, 500 a page by
default and at most 5,000. While `truncated` is true, send `next_cursor` back as
`cursor` with the same `since`, `until`, identity fields and `kinds`; a read that sent
no `until` keeps the first page's time on every page.

`coverage` is on every answer and names each reason the list may be incomplete: `since`
is before the history the namespace keeps, keys past the retention window may have
left, writes near `until` may not have settled, and `cut` with the number of keys left
when more pages follow. Under a retention window or an erasure that number is a lower
bound, at least one: a later page's counts leave out a key that has left since an
earlier page listed it. A key an unfinished erasure may reach is in no page and no
count, and a namespace under erasure answers as an empty one.

```python
    page = await agent.memory.changes(last_week, kinds=["deleted", "retired"])
    print(page["counts"], page["coverage"]["summary"])
    for change in page["changes"]:
        print(change["kind"], change["memory_key"], change["changed_at"], change["actor"])
```

`loom history changes --namespace <ns> --since <time>` prints the counts, one line a
change and the coverage sentence; `--all` follows the cursor, and `--fail-incomplete`
exits 3 when the last page is not complete or a page names a gap other than `cut`. On
the Memories page, **Changed since** under a record time lists the same changes, and
the address keeps the time as `?changed_since=`. The counts are chips: pressing one
keeps the rows to that kind and leaves the counts as they are. A row opens its memory
with the change's two versions ticked for a comparison.

For one instant, `memory.changes` with that `since` and a `namespace.rollback` dry run
to it name the same keys, with one difference: a judged retirement that took effect
after the instant is listed here as `retired`, and the dry run, which compares version
stamps, does not name it. `memory.changes` also reads any closed window, writes nothing
and adds the kind, the two versions and the writer of each change.

The op is experimental and is not in an MCP tool listing; an agent calls it through
`loom_op`. It adds no work to a write or to another read. A page reads the versions of
the keys up to the one that ends it, so its time follows the page size and not the keys
that come after. It reads further where the window changed few keys of a large scope,
or where few changes are of the `kinds` asked. The first page of a read also counts
the whole window, so its time grows with the keys the window changed; under a
retention window every page does.

Measured on one ClickHouse node, on 250,000 keys with ten versions each, of which
100,000 changed, in pages of 500: a page answers in 0.57 s at the median and 0.91 s at
the 95th percentile, inside the op's 1.5 s budget, and the first page in 1.9 s, past
it. For a window that changed about that many keys or more, narrow the read to an
agent, a user, a session or a shorter window.

```bash
LOOM_PAST_TIME_KEYS=100000 pytest tests/integration/test_memory_changes.py -k many_keys -s
```

## Who wrote it: actor and source class

The server stamps `actor` (`human:<subject>` or `process:<subject>`) and `source_class`
on every row from the token and the operation. The `source_class` values are in
[memory concepts](../../concepts/memory.md). A request may only downgrade its class to
`external`, `imported` or `derived`.

`memory.provenance` returns both, plus:

- `source_trace` and a `source_kind` derived from it, with a `source_label` in words;
- the `source_resource_id` the writer cited;
- the conversation `thread_id` and `thread_exists` (false when the namespace does not
  record transcripts, when the transcript is gone, when the caller's read scope does not
  read it (a token narrowed to one user or one session reads none), when none of its
  turns is in the caller's [session reach](../../architecture/security.md#session-reach),
  and when the namespace directory or the thread could not be read, which `degraded` names
  as `thread_unread`);
- the authored links (`memory.link`) touching the row.

The first rule that matches the trace names the kind. The `source` of a listed
[proposal](writing.md#proposals) names its `kind` by the same rules.

| `source_trace`                                            | `source_kind`  |
| --------------------------------------------------------- | -------------- |
| empty                                                     | `manual`       |
| `conversation:<thread>`                                   | `conversation` |
| `learning:<candidate>`                                    | `learning`     |
| `run:<run>`                                               | `run`          |
| `contrast:<session><<session>`                            | `contrast`     |
| `curated_doc://<address>#<heading>`                       | `document`     |
| `extract:...`, `pipeline:set_from_messages`               | `extracted`    |
| `observe...`                                              | `observed`     |
| `consolidate...`, `memory.consolidate`, `profile.fold...` | `consolidated` |
| any other `<scheme>://...`                                | `app`          |
| anything else                                             | `other`        |

Search hits carry `source_class` and `verified`, which the optional trust term
(`LOOM_MEMORY_SEARCH_TRUST_WEIGHT`) reads.

A row that an accepted [correction plan](../../architecture/corrections.md#the-published-row)
published carries the trace `correction:<correction_id>:<item>`, the reviewer as
`actor`, the class `derived`, the first cited document as `source_resource_id`, and the
grade `cited` with the references to the cited revisions. A `memory.update` that keeps
the text keeps the trace; a `memory.set` or `memory.pin` of the row, a revision that
holds another text, a copy of the row and a restored row drop it. The server alone writes a `source_trace` that
starts with `memory.delete_version:`, `copy_rule:` or `correction:`: a caller's write
that carries one is refused with 422.

The [knowledge factory walkthrough](../../use-cases/knowledge-factory.md#revise-the-lesson-and-verify-its-history)
shows how to revise a saved lesson after its source changes and check the new
citation alongside the old wording.

## Evidence: which turns a fact came from

Extraction links each fact to its turns in `loom.memory_belief_sources`.
`memory.evidence(memory_key)` returns those links with the turn's text (up to 600
characters), role, time, the supporting `span`, and how the link was made:

| `scope`   | `support_type`    | Meaning                                                      |
| --------- | ----------------- | ------------------------------------------------------------ |
| `cited`   | `extracted_from`  | The extractor named the supporting turn.                     |
| `lexical` | `lexical_support` | The server matched the fact to its best turn.                |
| `window`  | `window`          | Nothing matched; the whole extraction window is linked.      |
| `derived` | `derived_from`    | Consolidation lineage: the item is the source memory's text. |

The response counts links by scope, so a check can tell a cited fact from a loosely tied
one. For a conversation's exact wording, `memory.recall` searches the stored turns
([extraction](./extraction.md)).

An item also names the recorded turn it came from. A capture may send each message's
`msg_id`, its id in the conversation recorded under the request's `session_id`; the Claude
Code and Codex plugins send the transcript row's id, or the turn journal's, which their
conversation capture records the turn under. The evidence row keeps it in its metadata.
`thread_id` is the row's `session_id` when that conversation holds a live turn in the
caller's session reach, as `conversation.get` opens one
([session reach](../../architecture/security.md#session-reach)), `msg_id` is the turn while
it is live and in reach, and `recorded` says whether there is a conversation to open; it is
null when the capture named no session (`session_id` `-`), for a `derived` item, and when
the item's evidence row is not readable: deleted, or outside the user or session a token is
bounded to. A token bounded below the namespace gets no link. When the namespace directory
or the turns cannot be read, no item gets a link, the excerpts are still served, and
`degraded` names `turn_links_unread` ([conversations](../conversations-and-sessions.md)).
In the memory drawer's Evidence section, **Open turn** opens the replay at the turn,
reading up to five pages of turns to reach it, and **Open session** opens the conversation
when the turn is gone or the capture named no turn. Otherwise an item whose capture named a
session says it is not in Conversations for the reader, in one text whether it was not
recorded, was deleted or is out of reach.

## Lineage

- `memory.consolidate` and period digests write one `derived_from` link per source into
  `loom.memory_belief_sources`; `memory.evidence` returns them as `derived` items.
- A session digest lists the keys it compressed (`derived_from` on a `summary` hit).
- `memory.lineage` (`scope="shared"`) walks a shared memory's promotion: the event, who
  promoted it, the supporting rows, the learnings candidate it came from when one matches
  (`match_confidence` `exact` or `inferred`), and the audit events. `mechanism` is
  `review`, `import`, `auto` or `unknown`.
- `memory.backlinks` is the inverse: what points at a row.

`memory.delete` retires a consolidated summary whose sources are all gone and downgrades
one with surviving sources to `conflicted`.

## Attestation: `memory.verify`

`pinned` and `confidence` do not say who checked a fact. `memory.verify` records that: the
actor from the caller's token and the content hash they attested. Address the row by
`memory_id`, or by `namespace` and `memory_key` with the writer identity. It needs writer
on the row's namespace.

Send `if_match_sha256`, the `content_sha256` that `memory.get` or `memory.get_by_id`
returned for the content being attested, and the call attests only that content. A row
that holds other content answers 409 `PRECONDITION_FAILED` with `current_sha256` and
writes nothing: read the row again and attest what it says, never the returned hash
unread. The 409 of a `high` row carries no hash. `revoke=true` takes the same
precondition. Without the field the call attests the row as the server reads it, so an
edit that lands after the caller's read is attested unseen.

```bash
loom call memory.verify memory_id=<memory_id> if_match_sha256=<content_sha256>
```

`memory.get` and `memory.get_by_id` return `verification`, derived from the stored hash
and the row's current one:

| `verification` | Meaning                                                           |
| -------------- | ----------------------------------------------------------------- |
| `human`        | A person attested and the content has not changed since.          |
| `process`      | A service account attested and the content has not changed since. |
| `stale`        | Someone attested, and the content has changed since.              |
| `none`         | Never attested, or revoked.                                       |

`namespace.worklist` lists the active and conflicted rows of a namespace whose
verification went stale, under its `stale_verification` kind, the most read key first,
with who verified each and when
([the worklist](../namespaces-and-sharing.md#the-worklist)).

- An edit does not clear an attestation; it makes it `stale` until someone re-verifies.
- `revoke=true` clears it; revoking a row with no attestation writes nothing
  (`changed=false`). Every attestation writes a version dated now, a repeat by the same
  actor on an unchanged row too, so a "still true" after a PR merges keeps a memory that
  names it ([memories made stale by an event](../../architecture/memory-architecture.md#memories-made-stale-by-an-event)).
- A row whose `expires_at` has passed answers `found=false`, as `memory.get` reads its
  key: it takes no attestation and no revoke.
- Without sign-in, a call with no `actor` attests as `human:you` only when it is the
  single user's own HTTP call from this machine; otherwise (over MCP, or on a server with
  no single user) it is refused with 422, and an agent passes `actor: "process:you"`.
- The `human:` prefix comes from the token, so an agent cannot mark its own write human.
  The body's `actor` is read only in dev mode without auth. On a single-user server only
  this machine reaches, the one `human:` actor is `human:you`, named or by default, and
  it is accepted only from the HTTP op transport on this machine, never over MCP
  ([the one user](../../architecture/security.md#the-one-user)).
- Snapshots and restores carry the attestation columns; a restore never strips
  `verified_by`.

### A decision's review records

For a decision, the attestation is not the whole story. Every confirmation of a decision
is a review record in `loom.decision_reviews`, and the records are what is true:
`verified_by`, `verified_at` and `verified_sha256` are their projection. Every read of a
decision (`memory.get`, `memory.get_by_id`, search, recall, a list, `decision.chain`)
serves `confirmation`, folded from its records:

| `confirmation` field | Meaning                                                                                                                                                           |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `state`              | `confirmed`: one or more people stand behind the current content; `corrected`: the current content is a reviewer's correction they confirmed; else `unconfirmed`. |
| `by`                 | The people who confirmed the current content and have not withdrawn, newest first, one entry each, with `actor`, `at` and `participant`.                          |
| `process_checked`    | A service account checked the current content. It is not a confirmation.                                                                                          |
| `stale_review`       | A person confirmed an earlier content: read it again and confirm.                                                                                                 |
| `needs_evidence`     | A steward asked for evidence after the newest confirmation.                                                                                                       |
| `marked_wrong`       | The standing mark that keeps the decision out, with who and when; `null` when none stands.                                                                        |

How the existing ops map onto records, for every decision:

| Call                                                  | Record                                                  | Repeated                                   |
| ----------------------------------------------------- | ------------------------------------------------------- | ------------------------------------------ |
| `memory.verify` by a person                           | `confirm`                                               | No record; `verified_at` moves to now      |
| `memory.verify` by a service account                  | `process_checked`                                       | No record                                  |
| `memory.verify revoke=true`                           | `cleared`, when something stands at the current content | Nothing stands: no record, `changed=false` |
| `stewardship.review result=confirmed`                 | `confirm`                                               | No record; `verified_at` moves             |
| `stewardship.review result=correction_requested`      | `cleared`                                               | Nothing stands: no record                  |
| `stewardship.review result=needs_evidence`            | `cleared` and `needs_evidence`                          | One record per change of state             |
| `decision.review action=confirm` by a person          | `confirm`                                               | No record, `changed=false`                 |
| `decision.review action=confirm` by a service account | `process_checked`                                       | No record, `changed=false`                 |
| `decision.review action=withdraw`                     | `withdraw` of the caller's standing confirmation        | No record, `changed=false`                 |

`verified_by` names the earliest person still standing behind the current content who
is not the decision's writer; else the writer, when they confirmed it; else the earliest
service account check. `verified_at` is the newest standing record of that kind. A second
person's confirmation leaves `verified_by` on the first and moves `verified_at`; a
withdraw moves `verified_by` to the next person who stands. The writer comes last
because every reader of `verified_by` (`reviewed_only`, a copy rule's `verified`
condition) asks whether another person stands behind the row. Actors are compared and
stored case-folded.

An attestation made before review records were kept, by a server build that writes
none, or restored by `namespace.restore`, reads `confirmed` at once: a read folds it as
an `upgrade` record of the attestation's actor, and the `decision_cascade` worker stores
that record. A decision holds at most 500 records; past that, `memory.verify` and
`decision.review` answer 422 `review_history_full` and the decision reads `unconfirmed`. Record it again with
`decision.record` to review it. A read that could not fold a decision's records names
`decision_trust: review_records_unread` (or `review_records_over_cap`, past the limit)
in `degraded` and serves it `unconfirmed`; the dashboard and `loom review show` then say
the decision's reviews could not be read instead of labelling it.

A review writes its record, then the attestation. When the second write fails, a retry
finishes it (a repeat writes no record), and so does the `decision_cascade` worker's next
pass, which reconciles every decision with a new record.

`memory.get` and `memory.get_by_id` take `include_reviews=true` to return `reviews`,
every record of the decision in order: `action`, `via` (`memory.verify`,
`stewardship.review`, `decision.review` or `upgrade`), `actor`, `at`, `participant`,
`fields` (the names a correction changed) and, for a correction, `before` and `after`,
the decision's text at those versions as `memory.history` serves them, `null` when that
version is gone or the decision reads `high`. A reject's `reason` and a reviewer's
`note` are served only to writers of the namespace. `loom review show <memory_id>
--history` prints the same list. The field is not listed on MCP tools.

### Confirming a decision: `decision.review`

`decision.review` is a person's review of one decision, by its `memory_id`:
`action=confirm` with the `content_sha256` the person read in `if_match_sha256`, or
`action=withdraw` to take back their own confirmation, which leaves the decision's text
as it is. A confirm of other content than that hash answers 409 and writes nothing. A
confirm of a meeting or Slack decision says the conversation decided it, as written, not
that the person agrees; a confirm of a document or recorded decision says it is right,
as written. `note` (up to 500 characters) is kept on the record and served only to
writers.

Who may confirm:

- A writer of the decision's namespace confirms any decision.
- A person whose verified email is on the meeting's attendee list, or among the people of
  the Slack conversation, confirms that decision with read access. Loom matches the emails
  tied to the person's account (an SSO account's email, or one linked to it through an
  invitation, [Membership and grants](../namespaces-and-sharing.md#membership-and-grants))
  against the emails the item recorded, case ignored, never a display name. The record
  says `participant: true`.
- A service account's confirm needs write access and is recorded as `process_checked`,
  which is not a confirmation. Only a person withdraws.
- A decision marked wrong takes no review (422 `marked_wrong`); a withdraw with nothing of
  yours standing answers 422 `nothing_to_withdraw`.

`memory.get` and `memory.get_by_id` of a decision serve what the caller may do:
`review_actions` (`confirm`, `withdraw`), `review_refusals` (each closed action and its
reason: `writer_required`, `not_participant`, `no_participant_emails` or
`person_required`) and `review_refusal_text`, the sentence a person reads for each
refusal. A `not_participant` sentence names the caller's own verified email, so a person
signed in under another address knows to link it; no refusal names anyone else's email,
and the op's own error messages name none. `caller_participant` says whether the caller
is on the participant list, and `caller_review` the action of their standing review.
The meeting's emails are read for this even when the meeting lives in a namespace the
caller cannot read; nothing else of it is served. A read that could not decide the actions
offers none and names `decision_trust: item_facts_unread` or `roles_unread` in `degraded`.

A review runs under the decision's review lease and decides on the head it reads there:
two reviews of one decision are ordered, and a confirm whose decision changed while it
waited answers 409. A repeat writes no record and finishes any attestation write an
earlier attempt left undone. The audit row (`decision.review`) names the decision, the
action, the hashes, the record and whether the caller took part, never the note.

| Surface        | Confirm or withdraw                                                                                  |
| -------------- | ---------------------------------------------------------------------------------------------------- |
| Op             | `POST /v1/decision.review`                                                                           |
| MCP            | Not listed: only the person confirms, so an agent's call is refused with where the person does it.   |
| Python SDK     | `agent.decision.review(memory_id, "confirm", if_match_sha256=sha)`, `"withdraw"`                     |
| TypeScript SDK | The generated op call for `decision.review`                                                          |
| CLI            | `loom review confirm <memory_id> --namespace <ns> --from <file> --apply`, `loom review withdraw ...` |
| Dashboard      | **Confirm** and **Withdraw my confirmation** in the memory drawer, in place of **Verify**            |

## Scrubbing history: `memory.redact`

`memory.redact(memory_id, version)` scrubs one historical version's text everywhere it is
copied, and every profile version a model built from the memory. It stamps `redacted_at`
and `redaction_reason`, and keeps the rows and their audit entries. Use it for a secret or
personal detail that leaked into an earlier version.

| Where                                             | What happens                                                                                                                                                                                                                   |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `loom.memory`, `loom.memory_versions`             | `value` becomes `"[REDACTED]"`; `value_json`, `evidence`, `rejection_reason`, `entities` and `concepts` are cleared.                                                                                                           |
| `loom.memory_embeddings`, `loom.memory_chunks`    | Rows whose excerpt or chunk hash is not the live head's are deleted; the live head's rows stay.                                                                                                                                |
| The user's profile versions built from the memory | Every version whose trace names the memory is scrubbed the same way, the live head included, with its key's derived rows.                                                                                                      |
| `loom.shared`, a copy promoted from the key       | Every version whose `value` is the redacted text becomes `"[REDACTED]"`, and its search rows are deleted. A live copy stays promoted until an admin demotes it.                                                                |
| A decision's typed record                         | The record `decision.record` wrote with a redacted version is deleted from `loom.memory_records`, `loom.memory_record_versions`, `loom.memory_record_fields` and `loom.memory_record_conflicts`. The live head's record stays. |

A decision's record holds the fields its version's text was built from, so it is deleted
with the version: `memory.record.history` of that record returns nothing, and
`records_deleted` counts the records (0 for any other memory, and on a repeat). The
redacted version row stays as the marker. A record that states the redacted text is
deleted whichever version of the key it was written with, the live head's aside. The
key's other records keep every field; a conflict row that named the deleted record goes
with it.

A reviewer's reason can quote the value it rejects, so a rejected version that is scrubbed
loses its `rejection_reason` and stays `rejected`. That holds for the version the call
names, for the later versions of the key that copy its text and for the profile versions
it reaches. A version with other text keeps its own reason. A version that an earlier
build redacted still stores its reason
([rolling upgrades](../../architecture/rolling-upgrades.md#the-rules)), until the
redaction is made again: a repeat of `memory.redact` on the same `(memory_id, version)`
scrubs the named version again, and each copy or profile version it reaches that is
redacted and still stores a reason. `memory.history` returns no reason for a redacted
version, whatever is stored.

- When a decision's row was revised without a new record (`memory.update_by_id`), the
  key's active record is the one written with the older version. Redacting that version
  deletes it, and the decision reads as a row without a record (`decision.chain` shows no
  decision for it, `decision.outcome` answers 404) until it is recorded again.
- A record a caller wrote with `memory.record.write` under its own schema, or under the
  `decision` schema with a `memory_id`, is the caller's content, not a copy of a memory
  version: a redaction does not reach it. A record written under the `decision` schema
  with the decision's key and writer and no `memory_id` is read as the version's.
- A record `memory.set_from_messages` projected from a transcript is covered by
  [erasure](./retention-and-erasure.md#erasure), as its source transcript is: a
  redaction does not reach it.

Out of scope: tags, files, `content_sha256`, `loom.memory_evidence` (owned by erasure), the
lineage tables (ids and hashes only) and the entity graph. A shared copy is left as it is
while the live head holds the redacted text too (an edit reverted byte for byte).

- It refuses the memory's live head (`refused_head=true`): delete or rewrite the key
  first. A scrubbed live profile is left out of renders, packs and profile search until the
  worker rebuilds it.
- Both lock modes refuse it, on the memory's own key and on any profile key it reaches.
- It deletes cached `memory.ask` and `code.ask` answers and precedents that quoted the key
  or a shared copy's key (`cache_rows_deleted`, `precedent_rows_deleted`). For a profile key
  it reaches, the deletion is org-wide: every user's profile has the same key, so it clears
  every cached answer and precedent in the org whose window held that key, in every
  namespace.
- The namespace is checked after the fetch; a refusal answers `redacted=false`, not 403.
- A version that does not exist answers `redacted=false` and scrubs nothing, no profile
  version included.
- It runs a synchronous `ALTER TABLE … UPDATE` on the two memory tables (and on
  `loom.shared` when a copy still holds the text) and a lightweight `DELETE` on derived
  rows: an administrative call.

Writes that race the redaction of a shared copy:

- a search row the embedding worker writes after the purge, from a stub it read before,
  stays until the next redact of the key;
- a promotion of the key loses its search row until it is promoted again;
- a demote that read the copy before the scrub writes its tombstone with the text, which
  stays until that version is redacted again.

A write that races the redaction of a decision's record: a `decision.record` of the same
key that lands while the purge runs can copy the record being deleted, as the superseded
row it leaves behind. A repeat of the redaction deletes that copy.

A copy that a later promotion of its key replaced, and that `loom.shared` has since merged
away, is found in `loom.shared_versions`, the history of shared copies, and scrubbed
there, so a search at a past record time does not return it. A copy written before that
table existed and merged away since is in neither table and is not found. Cached answers
under a key other than the redacted one stay until they expire.

A copy whose value is `"[REDACTED]"` counts as one an earlier redact scrubbed, so a memory
that holds that text itself and was promoted loses its search rows to the next redact of its
key.

The profile reach and its limits are in [security](../../architecture/security.md#sensitivity).
To remove a person's data everywhere, use [erasure](./retention-and-erasure.md#erasure).

## Rolling a namespace back: `namespace.rollback`

`namespace.rollback(as_of)` re-inserts, for each key, the highest version at or before
`as_of` as the new head, and tombstones keys created after it. The rollback is itself new
versions, so it can be undone the same way.

- Dry run by default, reporting `reinstate`, `remove` and `sample`; `dry_run=false`
  applies it.
- `memory_keys` (up to 500) restricts it; `max_keys` (default 5,000) bounds one call and
  `truncated` says to call again.
- The `embedding_worker` re-embeds reinstated heads.
- The instant is inclusive to the microsecond: a rollback to the recorded time of a
  version keeps that version.
- An `as_of` older than the namespace's retained history, or in the future, is refused.
  So is one before the start of the
  [retention window](./retention-and-erasure.md#configured-retention) in force: no
  version from before it is retained, and the refusal names the earliest instant
  accepted. Both answers are the same before and after a merge removes the versions
  past the window.
- A key older than the retention window in force has no retained version: the plan reads
  none of its versions, whether or not a merge has removed them, and leaves the key as it
  is. A window that was lengthened or cleared no longer covers the keys whose history it
  removed: the plan lists such a key under `remove`, so read the dry run first.
- The plan tests the window on the `created_at` a row carries, which is not always the
  time the row reached the namespace. A row that `namespace.restore` or an import wrote
  keeps the `created_at` of its source, and a head that a rollback reinstated from an
  earlier life of its key keeps that life's. Once such a `created_at` is older than the
  window, the plan leaves the key when the history retains no version of it at or before
  `as_of`, even when it reached the namespace after `as_of`; with a retained version, the
  plan reinstates that version over a head written after `as_of`, and leaves a head
  written at or before it. The dry run shows what the plan holds.
- Where a [regression suite is required](../regression-suites.md#require-passing-results),
  the dry run lists in `held` the reinstated keys the suite holds, up to 50 in the plan's
  order, each with its suite, revision, state and the `content_sha256` to record results
  under, and counts them all in `held_total`. A key is held when the version it goes
  back to would serve text the key does not serve now and the suite has no passing
  results for that text at its current revision. A version that comes back as a
  deletion, a redacted version, a version whose text the key already serves and every
  removal are never held.
- `dry_run=false` with any held key answers 409 `CHECKS_REQUIRED` with the same `held`
  and `held_total`, and writes nothing: no memory, no audit row. Three ways on: record
  passing results for each listed hash with `knowledge.suites.submit_results`, turn the
  suite's requirement off, or roll back the keys that are not held by naming them in
  `memory_keys`. The hash of a memory graded `high` is not listed (`""`): read it from
  the key's newest version at or before the instant, with `memory.history` and its
  `until`. The key's live row holds another text and another hash.
- A requirement published while a rollback is being applied stops it at the batch of
  500 keys that holds a covered key, with the same 409. The batches before it stay, the
  audit row records what was written with `completed: false`, and the same rollback can
  be sent again: its dry run lists the held key.
- When the suites cannot be read, the dry run and the apply answer 503.

```bash
curl -sX POST http://localhost:7777/v1/namespace.rollback \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","as_of":"<YYYY-MM-DD>T09:00:00Z"}' \
  | jq '{reinstate, remove, truncated, sample, held, held_total}'
```

## Snapshots: `namespace.snapshot` and `namespace.restore`

`namespace.snapshot` exports a namespace's curated state as JSON: every memory row with
`version`, `content_sha256`, `actor`, `source_class`, validity and attestation columns,
the per-type configuration, the grants, and up to `include_audit_tail_n` recent audit
rows (default 1,000). `include_embeddings` is false by default, so the target re-embeds
under its own model.

`namespace.restore(target_namespace, payload)` writes the payload back as version rows.
It is idempotent on `snapshot_id` (a rerun answers `restored=false`). It restores into a
fresh namespace (the caller, or a delegated token's creator, becomes admin; refused for a name with no row that already
holds data or grants, unless the caller already administers it) or one the caller administers;
`rebind_agent` reassigns every row's writer. Restored rows are `imported`.

A restore into a namespace with a
[required regression suite](../regression-suites.md#require-passing-results) is refused
whole, with 409 `CHECKS_REQUIRED`, while the suite has no passing results for a text the
payload would newly serve under a covered key. The refusal lists up to 50 held keys in
`held`, each with the hash to record results under, a memory graded `high` included,
counts them all in `held_total`, and changes nothing: no memory is written, a
soft-deleted target stays inactive, no grant is written and the `snapshot_id` is not
recorded. Record the results and send the same payload again. Text a key already serves
is not held, and a namespace the restore creates has no suite.

A snapshot is not a deployment backup; see
[backup and recovery](../../operations/backup-and-recovery.md).

## Stewardship

A shared memory or a document can have a steward: the account or group that answers for
it, and an interval in days at which it is reviewed. A namespace admin assigns one, a
person who can write the namespace records a review of the content they read, and every
viewer reads who maintains what. A state says whether an item's review is current; it
changes nothing about how the memory or the document is served, ranked or expired.

| Operation            | Role   | Answers                                                                             |
| -------------------- | ------ | ----------------------------------------------------------------------------------- |
| `stewardship.assign` | admin  | Name the steward and the interval of a memory or a document, or the fallback.       |
| `stewardship.review` | writer | Record a person's review of the content they read. It changes no value.             |
| `stewardship.list`   | viewer | The namespace's items under stewardship, those needing attention first, and counts. |
| `stewardship.get`    | viewer | One target's assignment, state and newest reviews.                                  |

```bash
loom call stewardship.assign namespace=<ns> target_kind=memory target_key=glossary/sla \
  agent=<agent> steward=ana@example.com review_every_days:=90
loom call stewardship.list namespace=<ns>
```

A memory target is addressed by the row's agent and key: `agent` is the agent that wrote
the memory, as `memory.list` returns it. `loom call`, the Python SDK and MCP send the
caller's own agent on a call that leaves `agent` out, which names another row, and an
assignment of a key that agent does not hold answers 404. The namespace target is one
row whatever `agent` the call carries.

A document target is `target_kind=document` with the document's `source_uri` as
`target_key`; `agent` is not read. It names a document of the namespace itself, the kind
every reader of the namespace sees. A document that belongs to one user takes no steward
and answers 404, as a missing one does. A copy of a
[connected source](../knowledge.md#document-sources) takes no steward either and answers
the same 404: `knowledge.list` shows it among the namespace's documents, and Loom stores
it apart from them.

```bash
loom call stewardship.assign namespace=<ns> target_kind=document \
  target_key=handbook/refunds.md steward=ana@example.com review_every_days:=90
```

A steward is a Loom account that holds a direct grant of writer or above on the
namespace, or `group:<id>` of a live group with a member. A role carried only by a token
is not a grant: give the account one with `grants.create` first. `target_kind=namespace`
names the fallback steward, a person who answers for every item whose own steward cannot
act. The interval is 30 to 730 days; `review_every_days:=0` ends stewardship of the
item. A namespace holds at most 500 items under stewardship, memories and documents
together.

Each item carries a `state`, the first of these that holds, and a `problem` when its
steward cannot act:

| `state`                | Meaning                                                     |
| ---------------------- | ----------------------------------------------------------- |
| `missing`              | The item has no content a steward can review.               |
| `never_reviewed`       | Nobody has reviewed it.                                     |
| `out_of_date`          | The content changed after its newest review.                |
| `correction_requested` | The newest review asked for a correction.                   |
| `needs_evidence`       | The newest review asked for evidence.                       |
| `overdue`              | The interval has passed since the newest confirming review. |
| `due`                  | The interval passes within 14 days.                         |
| `current`              | Reviewed, unchanged and inside the interval.                |

| `problem`          | Meaning                                                                |
| ------------------ | ---------------------------------------------------------------------- |
| `unassigned`       | The item has no steward.                                               |
| `steward_revoked`  | The steward can no longer sign in.                                     |
| `steward_no_grant` | The steward holds no direct grant of writer or above on the namespace. |
| `group_inactive`   | The steward is a group that no longer exists or has no member.         |

`responsible` names who should act: the steward, or the fallback steward when the
steward is a group or has a problem. `stewardship.list` takes `state`, `problems_only`
and `mine` (the items the caller is responsible for) as filters; its `counts` cover
every item whatever the filters. `counts.nobody_to_act` is the number of items that
have a state and nobody responsible: no steward that can act and no fallback steward
that can. A document's item carries `open_marks`, the open marks on its sections
([stale documents](../living-documents.md#the-stale-list)): null for a memory and when
the count could not be read, which the answer's `degraded` names as
`open_marks_unread`. To a writer of the namespace it also carries `open_drafts`, the
agents' drafts of the document that wait for review
([reviewing drafts](../living-documents.md#reviewing-drafts)): null for a memory, to a
viewer, and when the count could not be read (`open_drafts_unread`). A namespace that
named a reminder inbox gets a
[weekly reminder task](../../architecture/stewardship.md#reminders) while an item
waits; it also counts the namespace's document sections to recheck.

An item reads `missing` when its memory was deleted or renamed, was superseded,
rejected or left as a proposal, is a duplicate of another row, is of high sensitivity,
or is longer than 16,384 bytes; store a longer text as a document. A rename detaches the
steward, because the assignment names the key: assign the steward to the renamed key and
end the old item.

A document's item reads `missing` when the document was deleted, belongs to one user, or
its row holds no content hash; write such a document again to give it one. A document
moved to another namespace (`knowledge.move`) detaches the steward as a renamed memory
does: the assignment names the `source_uri` in the namespace it was made in.

### Recording a review

A review is three calls: list what is yours, read the content, record what you found.

```bash
loom call stewardship.list namespace=<ns> mine:=true
loom call memory.get namespace=<ns> agent=<agent> memory_key=glossary/sla
loom call stewardship.review namespace=<ns> target_kind=memory target_key=glossary/sla \
  agent=<agent> result=confirmed if_match_sha256=<content_sha256>
```

`if_match_sha256` is the `content_sha256` that `memory.get` returned with the text you
read. A memory that holds other content answers 409 `PRECONDITION_FAILED` with
`current_sha256` and records nothing: read it again and review what it says, never the
returned hash unread.

A document is reviewed the same way, with `knowledge.get` as the read:

```bash
loom call knowledge.get namespace=<ns> source_uri=handbook/refunds.md
loom call stewardship.review namespace=<ns> target_kind=document \
  target_key=handbook/refunds.md result=confirmed if_match_sha256=<content_sha256>
```

The hash covers the document's title and its extracted text, in Unicode NFKC form with
every run of spacing and line breaks counted as one space. The description, the tags and
the bytes of the original file are not part of it. So an edit to spacing or line breaks
alone keeps the review, and so does a sync that writes the same title and text again; an
edit to a word of the title or the text makes the item read `out_of_date`. The review
covers the text `knowledge.get` returned and nothing the extraction did not read: when
the answer's `coverage` names failed or lost parts, the original file holds content the
review does not cover. An answer with no `content_sha256` has nothing to send, and the
document takes no review until it is written again.

When a document's text is stored again after its review and still has the reviewed
hash, the review stays as it is and the item carries `rewritten_since_review: true`;
the Stewardship tab marks it **Text stored again since the review**, with a link to the
document. The next review clears the mark
([what sets it](../../architecture/stewardship.md#text-stored-again-since-the-review)).

`result` is one of:

| `result`               | Records                                           | Also                                         |
| ---------------------- | ------------------------------------------------- | -------------------------------------------- |
| `confirmed`            | The content is still right.                       | Attests the memory, as `memory.verify` does. |
| `correction_requested` | The content needs a correction. It holds no text. | Removes a live attestation of that content.  |
| `needs_evidence`       | The content needs a source. It holds no text.     | Removes a live attestation of that content.  |

The last column is for a memory. A document has no attestation, so its review records
the review and nothing else.

A review holds no text, so what a correction request finds wrong goes into a
[knowledge report](../knowledge.md#knowledge-reports) on the content that was read,
filed before the review:

```bash
loom call knowledge.reports.submit namespace=<ns> agent=<agent> kind=incorrect \
  target_kind=memory target_key=glossary/sla target_version=<version_text> \
  target_sha256=<content_sha256> problem="The response time is 4 hours, not 8."
loom call stewardship.review namespace=<ns> target_kind=memory target_key=glossary/sla \
  agent=<agent> result=correction_requested if_match_sha256=<content_sha256>
```

`target_version` is the `version_text` and `target_sha256` the `content_sha256` that
`memory.get` returned. A document's report names `target_doc_id`, the `doc_id` that
`knowledge.get` returned, and its `revision` as `target_version`. A memory or a document
written since the read answers 409 and files nothing: read it again, then report and
review what it says. The same words from the same reporter about the same item return
the report already filed, in the `state` it is in now: when that is `resolved` or
`dismissed`, say what is wrong now in other words to file a new one. The review does not
require a report. The dashboard's review dialog makes both calls in this order, so a
review it records as `correction_requested` has its report, and a refused report or a
closed earlier one records no review.

A review needs the writer role on the namespace and a signed-in person: sign in with
`loom login`, or mint the token with `--user-token`. A service account answers 403.
Being named the steward grants nothing, and any person who can write the namespace
reviews; the review names who did. A confirm sets `next_review_at` one interval ahead,
and the item reads `due` inside its last 14 days and `overdue` after. An edit of the
content makes the item read `out_of_date` until its new content is reviewed.
`stewardship.get` returns the item's 20 newest reviews, each with `of_current_content`.

### Verification and review

Verifying a memory and reviewing it are two acts with two records. A document is
reviewed and never verified.

|                          | `memory.verify`                                  | `stewardship.review`                                         |
| ------------------------ | ------------------------------------------------ | ------------------------------------------------------------ |
| Who                      | A writer; a service account attests as `process` | A writer who is a signed-in person                           |
| Records                  | Who attested which content                       | Who reviewed which content, and the result                   |
| Has a date that runs out | No                                               | Yes: `next_review_at`, one interval after a confirm          |
| After an edit            | `verification` reads `stale`                     | `state` reads `out_of_date`                                  |
| Repeated, unchanged      | Writes nothing                                   | Appends a review, so the date moves                          |
| Affects the other        | Records no review; a revoke undoes no review     | A confirm attests; another result removes a live attestation |

The four operations are not MCP tools of the default listings; call them by name through
`loom_op`. How the state is derived, what a review writes and what erasure removes is in
[stewardship](../../architecture/stewardship.md).

## The audit log

Every write that creates or changes memory leaves one hash-only row in `loom.audit_log`
(key, id, content hash, actor, source class, verdict; never the value). Hourly
checkpoints chain the log. See [audit](../observability/audit.md).

## Limits

- **Redaction of a merged-away version is best effort** in `loom.memory`; the mirror is
  scrubbed either way.
- **History is only as complete as the mirror.** A column added to `loom.memory` must be
  added to `loom.memory_versions` and its view in the same migration.
- **The record clock is the version history.** A read or a search at a record time
  reads `loom.memory_versions`; there is no separate transaction-time table.
- **`thread_exists=false` is not an error.**
- **A rollback does not restore hard-deleted keys** (`skipped_no_head`).

## Related

- [Writing memory](./writing.md)
- [Conflicts and refusal](./conflicts-and-refusal.md)
- [Retention and erasure](./retention-and-erasure.md)
- [Audit](../observability/audit.md)
