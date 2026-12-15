---
description: Review conflicting facts, choose which memory to keep, and block future writes that match a refused pattern.
seo:
  title: Resolve conflicts in AI agent memory
---

# Conflicts and refusal

Every memory write is judged against the facts the namespace already holds. A close but
different value is stored and flagged as a conflict, and the namespace owner decides
which fact stands: in the dashboard's Review queue, or with `conflicts.resolve`. Loom
picks a winner only where a policy or the conflict resolver says one row replaces another (see
[automatic retirements](#automatic-retirements)), and then records it so it can be
undone. Refusal works the other way: `blacklist.add` registers a pattern, and every
later write whose value matches it is refused. Restoring a deleted or retired memory,
restoring a namespace snapshot, rolling back heads and writing a consolidated summary
apply the target namespace's current blacklist too. A blocked restoration writes no
memory or search document; an Undo records no acceptance of the blocked value.
Namespace restore and rollback check every value to be revived before the first batch
writes. Namespace restore rechecks after writing its grants; rollback preflight reads
one bounded slice at a time. Tombstones remain allowed. This page owns the write verdicts and the
namespace conflict policies; the model behind them is in [memory
concepts](../../concepts/memory.md).

![The review queue: a conflicting fact with Keep, Drop and Allow both](../../assets/screenshots/review-queue.webp)

## How a write is judged

`memory.set`, `memory.bulk_set` (and so `memory.set_from_messages`) and `memory.update`
compare the new value with the active rows of the same `memory_type` in the namespace. A
write without a user is compared with every user's rows. A write that names a `user_id`
reads and is compared with that user's rows only, so its verdict never merges it into,
marks it a duplicate of, or retires or flags another user's row or a shared row (`user_id`
`-`); another user's or a shared pinned row still refuses it ([pinned facts](#pinned-facts)).
Same-key supersession under `newest_wins` and the value-update pass read the request's
scope, so under a namespace-wide token they can retire another user's row. A write is
compared only with rows of its own scope ([scoped
memories](../../architecture/memory-architecture.md#scoped-memories)): a write kept for
one session is compared with that session's rows, one kept for a branch with that
branch's rows, and a write that applies everywhere with the rows that apply everywhere,
so an override for one session is never merged into, a duplicate of or retired behind
the standing rule it sets aside, nor the other way round. Each write is judged:

- A canonical-form match is a **merge**: nothing is written.
- Cosine at or above the duplicate threshold, with the same content words and no
  differing values, is a **duplicate**; a value update falls through to the conflict check.
- Cosine at or above the conflict threshold with a different value is a **conflict**:
  the new row and each peer get `status='conflicted'` and are cross-linked through
  `conflict_with`.
- Under `newest_wins`, a value of the same shape with a different fill ("The office
  lease ends in 2025" → "... 2027") is an update: the older row retires (`refines`),
  unless the peer's `valid_at` is later than the new row's (a new row with a `valid_to`
  and no start is dated a second before it), or the peer's source stands above the
  new row's ([standing](#standing)): either answers `conflict`.

A `decision` row is identified by its key (category and scenario), not its text: in the
write-time conflict check, a peer under another key is never a merge, a duplicate, a
refinement or a pinned refusal, only a conflict ([decisions](../tasks-and-decisions.md#decisions)).
A `definition` row is identified by its key too, and is judged against no row under
another key: no write-time verdict, no supersession by the value-update pass, the
`newest_wins` named-fact path or a templated pair inside one batch, and no conflict mark.
`memory.consolidate` never takes it and the conflict resolver never judges one. Two
definitions under different keys that hold one name with different text are listed by
`memory.definitions.disputes`, which prefers neither and marks no row
([definitions that differ](../../concepts/identities-and-namespaces.md#definitions-that-differ)). Its
namespace-wide row is revised only by a write of that row: a write of its key by another
identity does not retire it, and a negative outcome's quarantine skips it. A
`memory.bulk_set` entry whose value is byte-identical to a live row of the same agent and
user, under another key or in another session, folds into that row, unless either is a
`definition`: a definition is written as its own row and is never the row an entry folds
into.

A memory nobody decided (`stage=undecided`, see [stage and
speaker](extraction.md#stage-and-speaker)) disputes nothing. Written, it is never a
conflict or a refinement: its `conflict` or `refines` verdict answers `clear` with no
peers. Under `newest_wins` its key retires no row, and neither the value-update pass nor a
templated pair inside one batch retires a row behind it. It owes the conflict resolver no
judgement. A merge, a duplicate, the blacklist and a pinned peer's refusal still apply. A
decided write leaves every undecided peer, whoever wrote it, out of its conflict and out
of what it asks the resolver to judge, a key only an idea holds in another session
included. The idea stays `active` and labelled until someone decides it, unless a decided
write retires it under `newest_wins` (a templated substitution or the same key) or the
value-update pass retires it behind a later-dated row. A pinned row is decided.

No verdict on the write calls an LLM. The [conflict resolver](#the-conflict-resolver)
judges flagged and nearby pairs afterwards.

A pair on the namespace's allowlist is not flagged while both rows hold the text it was
allowed for ([what an exception binds](#what-an-exception-binds)).

**Thresholds.** The conflict threshold comes from, in order: the memory type's
`dedup_threshold`, the namespace's `conflict_threshold`, the embedder calibration (with
`LOOM_ADAPTIVE_THRESHOLDS` on, the default), then `LOOM_CONFLICT_THRESHOLD` (0.85). The
duplicate threshold follows the same order without the type step, ending at
`LOOM_DUPLICATE_THRESHOLD` (0.97).

### Verdicts

Every write answers with `conflict_verdict`, the `peers` it was judged against (closest
first, at most five) and a `next` hint such as `memory.update(memory_key=<peer>, ...)`.

| Verdict     | Meaning                                                                                                                                                                                         | Row written                                                        |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `clear`     | Nothing close.                                                                                                                                                                                  | Yes, `active`.                                                     |
| `merge`     | The same fact after canonicalisation is already stored.                                                                                                                                         | No. The stored row is reinforced; `noop=true`, `merged_into_key`.  |
| `duplicate` | Near-identical to a peer but not canonically equal.                                                                                                                                             | Yes, `status='duplicate'` with `duplicate_of`.                     |
| `conflict`  | Close to a peer but different.                                                                                                                                                                  | Yes; both rows `conflicted` and cross-linked.                      |
| `refines`   | Under `newest_wins`, the same statement with a different fill, unless the peer's `valid_at` is later or its source stands above the new row's.                                                  | Yes; the replaced peer is superseded.                              |
| `rejected`  | Close to a pinned peer (a `decision`, a `definition`, and a restatement of another user's or a shared pinned value under a namespace-wide token excepted), or a changed value for a pinned key. | No. 409 `PINNED_CONFLICT` (a dry run returns the verdict instead). |

- Every verdict is deterministic and settled in the response.
- `dry_run=true` runs the whole check and writes nothing.
- The verdict is empty when no check ran: a non-searchable type or a `high` sensitivity
  row.

### Namespace conflict policy

`namespace.register` takes `default_conflict_policy`:

| Policy                     | Behaviour                                                                                                                                                                                                                                                |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `auto_reinforce` (default) | A contradiction is flagged for review; an update the conflict resolver is sure of retires the older row as `superseded` (history kept), and a less sure one is flagged. Two sessions' rows of one key are judged as peers, a `definition`'s never.       |
| `manual_review`            | Both stay live and the pair waits for review: the conflict resolver flags or clears, never retires.                                                                                                                                                      |
| `newest_wins`              | A templated substitution, or an update the conflict resolver is sure of, retires the older row as `superseded` (history kept). A write for a key retires every older live row with that key, whoever wrote it, except a definition's namespace-wide row. |
| `append_only`              | Every write is an event: no merge, duplicate or conflict verdict. A same-key rewrite stays last-writer-wins. The writer owns dedup.                                                                                                                      |

A `memory.bulk_set` reads the namespace's policy and conflict thresholds once per call,
and again each time the call starts over, which happens only under the Postgres
authority, when another write changed the namespace or one of its keys. Its verdicts,
same-key marks and supersessions follow that read, so a change made during the call
applies to them from the next call or the next start. When the read fails, each step
reads them itself. The retirement of a row whose single-valued relation a new value
closes reads the policy again when it runs.

Superseded rows are served only to reads that pass `include_superseded=true` (or an
`as_of` read of a time they held), and a served one names its successor. Under every
policy, a row is retired only behind a row whose source stands at least as high
([standing](#standing)).

### Pinned facts

`memory.pin` writes a fact and marks it pinned. A pin is a write-time rule, not a
ranking hint:

- A close write against a pinned peer of its own scope is refused with 409
  `PINNED_CONFLICT` (a `decision` or `definition` excepted, see above);
  `pinned_blocker_id` names the row. An override kept for one session or branch beside
  a pinned rule that applies everywhere is stored; `memory.apply_everywhere` on it is
  then checked against the rows that apply everywhere and answers 409 `PINNED_CONFLICT`.
  Under a namespace-wide token, a write that names its user and restates another user's
  or a shared pinned value contradicts nothing and is written as that user's row; under a
  token bounded to one user it is refused like any close write, so the answer does not
  tell which value another user pinned.
- A changed value for a pinned key is refused the same way unless the write itself pins.
- A byte-identical restatement passes and keeps the pin.
- In `memory.bulk_set`, an entry for a pinned key is skipped (`skipped_pinned`); one
  close to a pinned peer is listed in `rejected_pinned` (a `decision` or `definition`
  excepted, see above). Entries for one key settle in order, as separate `memory.set`
  calls would: an entry that is refused or merged leaves no value or pin for the next
  one, and repeating it gets the same verdict.

To change a pinned value, call `memory.update` (keeps the pin) or `memory.pin` (re-pins).

### A replaced value's restatements

A write that replaces a live value also judges the value it replaced. Another memory
that states the old value in other words is out of date once the value changes, and
nothing about the new value is close to it. So the replaced text is embedded in the
write's own embed request, and after the write its vector is compared, as a new write's
is, with the live (active or conflicted) rows of other keys of the replaced value's type
in the writer's scope, at that type's conflict threshold and the policy and allowlist the
write was judged by. When the write changes the key's type, the rows of the new type are
read too, at the new type's threshold; rows of any other type are not. Each row at or
above its threshold that does not restate the new value is flagged `conflicted` against
the row that holds the new value: its `conflict_with` names that row, its version goes
up, and nothing else of it changes.

The flag is one-sided. The row that replaced the value is not written and names none of
the rows flagged against it, so deciding a flagged row decides that row alone
([resolving conflicts](#resolving-conflicts)). Nothing is deleted.

Replacements that are judged so:

- `memory.set` on a key whose live value it changes, and `memory.update_by_id` or
  `memory.update` of a live row;
- `memory.bulk_set` (and `memory.set_from_messages`): each revised key, and each row of
  another session the batch retires by key under `newest_wins`, at most the batch's
  conflict-check cap of them in all; the replaced texts of its revisions ride the
  batch's one embed request, and the retired rows' texts take one more after the insert.

None is judged when the write is a dry run, a proposal, a `definition`, an undecided
write, an unchanged value, a write the verdict made a merge or a duplicate, a pipeline's
revision, or under `append_only`, nor when the new row or the replaced one has no vector
(`high`, or of type `episodic` or `profile`). A pinned row and an undecided row are
never flagged, nor a row the write's own verdict already flagged, nor one whose pair is
allowed against the new text ([what an exception binds](#what-an-exception-binds)). A row
whose pair was allowed against the old text is flagged: the allow was about that text.

The probe reads once the write is in, before the response, and never changes the
verdict. The flags are written after the response, each row under its key's write lock,
so a read made right after the write may not show them yet. When a read fails, the write
stands, the rows stay unflagged and the response's `degraded` names
`restates_unflagged`; rows a flag write leaves unflagged are logged and counted as
`restates.mark` [drops](../../operations/maintenance.md#memory-ingest-drops). The
rows a write flags are recorded in one `memory.restates_flagged` audit row, by id, key,
identity and content hash, never by value.

With the [conflict resolver](#the-conflict-resolver) on, the resolver reads a
restatement whose value it has not judged yet and judges it against the row that
replaced the value whatever their cosine, as it does any flagged peer it may read (not a
pinned row, nor one of another type, of another user or, for the anonymous user `-`, of
another agent): an update it is sure of can retire the restatement, and a compatible
pair clears the flag. Once the row that replaced the value is retired or deleted, that
read releases the flag instead. A restatement it judged before waits for a person, as
does one whose replacing row it may not read: from the side of the row that replaced the
value, the pair is judged only at `LOOM_MEMORY_CONFLICT_RESOLVER_MIN_SIMILARITY` or
more, which a restatement of the old value and the new value seldom are.

## Resolving conflicts

| Operation                    | Role   | Does                                                                                     |
| ---------------------------- | ------ | ---------------------------------------------------------------------------------------- |
| `conflicts.list`             | viewer | Unresolved conflicted rows with `conflict_with`; `count_only` or `keys_only` for badges. |
| `conflicts.propose_revision` | viewer | Suggestions (`revise`, `contract` or `allow`) with a rationale; changes nothing.         |
| `conflicts.resolve`          | admin  | Apply a decision to a row and its peers, or to one `peer_id`.                            |
| `conflicts.allowlist_list`   | viewer | Pairs marked as known-distinct.                                                          |
| `conflicts.allowlist_remove` | admin  | Remove a pair; it is flagged again on later writes.                                      |

A token whose read scope is narrowed to one user or session gets in a row's
`conflict_with` only the peers inside that scope, never the id of another, and
`conflict_with_hidden: true` when it left one out. A `conflicts.resolve` without
`peer_id` still writes every peer flagged against the row.

All five are HTTP, SDK (`agent.conflicts.*`) and dashboard operations. `conflicts.list`
and `conflicts.resolve` are MCP tools too: the `all` toolset lists both, `readonly` lists
`conflicts.list`, and every other toolset except `assistant` reaches them through
`loom_op`.

`conflicts.resolve` needs `admin`, with one exception: an agent of a workload trust
settles the conflicts of its own namespace. It holds that namespace's owner grant, its
token names the namespace as a writer's, and nobody may be at a dashboard for it. The
exception holds while the owner grant is live. It reaches no namespace the agent was
lent or granted, no restricted namespace and no other admin operation
([bots and CI](../../operations/sso.md#bots-and-ci)).

Where the namespace requires independent review
([the review rule](./writing.md#the-review-rule)), a person settles a conflict between
shared rows. A service account's or a pipeline's `conflicts.resolve` answers 403
`AUTH_INSUFFICIENT` with `reason: "review_required"` for every decision, `confirm` and
a decision over two definitions included, when the row or a peer it settles has no
`user_id` and no `session_id`; no row, exception or dispute changes.
`conflicts.bulk_accept` answers such a pair `failed` with the same message. When the rule
cannot be read, `conflicts.resolve` answers 503 `OVERLOADED`, and `conflicts.bulk_accept`
answers the pair `failed` with a reason that says so, writes nothing for it and settles the
other pairs of the call. Send the pair again in a new call: one repeated with the same
`Idempotency-Key` and body replays the stored answer. A conflict between one user's own
rows is settled as before.

`conflicts.resolve(memory_id, decision)`:

| Decision   | Effect                                                                                                                                                                    |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `revise`   | The chosen row wins: it returns to `active` and its peers are superseded behind it (`superseded_by`), as the conflict resolver retires a row.                             |
| `contract` | The chosen row is wrong: it is tombstoned and its peers return to `active`.                                                                                               |
| `allow`    | Both are distinct: every row returns to `active` and each key pair goes on the allowlist (`loom.conflict_allowlist`).                                                     |
| `confirm`  | Two definitions of one name disagree: the pair `memory_id` and `peer_id` name is recorded so, and no row changes ([a confirmed disagreement](#a-confirmed-disagreement)). |

`reason` goes to the audit trail, with `resolved_by` on a `revise` and a `contract`. An
`allow` and a `confirm` are recorded under the caller's token: the pair's `allowed_by` is
the token's actor, and a `resolved_by` in the request is ignored and named in
`ignored_args`.

A peer a `revise` supersedes is retired as the conflict resolver retires a row: it is no
longer served or found by search, `memory.get` of its key answers it with `status:
superseded` and the kept row's id in `superseded_by`, and `memory.history` keeps it. A
memory that [rests on it](../../concepts/memory.md#when-what-a-fact-rests-on-changes)
reads `superseded`, naming the kept row as its successor. `memory.restore` serves the peer
again at any time, recorded as an [Undo](#undo) that the conflict resolver honours while
the row holds that value. The row a `contract` tombstones is an ordinary tombstone, which
`memory.restore` revives within 14 days. A locked memory is never retired: a `revise` or
`contract` that would supersede or tombstone one answers 423 `LOCKED` and changes
nothing, and `allow` still settles the pair.

A resolve decides a row that `conflicts.list` shows. On a row that is not flagged, or on
a proposal awaiting review, it answers `resolved: false` and changes nothing. A resolve
writes the row and the peers flagged against it: those that await a decision and name
the row back in their own `conflict_with`. A row keeps its `conflict_with` once its
conflict is settled, so a peer settled earlier, revised since or still a proposal is
neither tombstoned nor returned to `active`, and neither is a peer flagged only against
other rows. A restatement of a replaced value is decided alone, since the row that
replaced the value does not name it ([a replaced value's
restatements](#a-replaced-values-restatements)). `allow` still puts each pair on the
allowlist. With `peer_id` the peer named must be flagged and name the row, or the answer
is `resolved: false`. The one exception is an `allow` that names a peer the row does not
list in `conflict_with`, described below.

The rows a resolve changes go in one insert, committed over the rows as the resolve read
them. A change another call makes in between refuses it, and no row is written: the
answer is `resolved: false` when a row no longer awaits a decision, 423 `LOCKED` when a
row it would retire was locked, and 503 `ADMISSION_CONTENDED` when the change lands
as the insert is committed. A refused resolve changes no memory and allowlists no pair,
and a 503 can be retried as it is.

`allow` writes its pairs once that insert is accepted. When the allowlist write fails,
the call answers the error with the rows `active` and no pair: a retry answers
`resolved: false`, and the next write that conflicts flags the rows again.

An `allow` whose `peer_id` names a memory the row does not list in `conflict_with`
settles no conflict. It is a decision that two definitions of one name both apply
([definitions that differ](../../concepts/identities-and-namespaces.md#definitions-that-differ)),
and it needs `admin` on the namespace from the token itself: an agent of a workload
trust gets `resolved: false` for it on its own namespace, and nothing is recorded. It
takes the two definitions' content hashes as `approved_sha256` and
`peer_approved_sha256`, records the pair with both hashes and changes no row's status,
or it refuses by name: 422 `VALIDATION_FAILED` when the two are not live definitions of
the whole namespace that share a name and differ, or when no `reason` is given, and 409
`PRECONDITION_FAILED` when a hash is not the definition's current one. A pair allowed
while settling a conflict whose keys both start with `definition/` holds no hash and
allows no definition dispute. Declaring a period or a reason in a definition's
`applies_to` edits the definition, so the decision ends and is taken again on the new
text.

### A confirmed disagreement

A dispute between two definitions is derived at each read and reads `suspected` while no
record covers the two texts as they read now. A `confirm` records that an administrator
looked and that the two definitions `memory_id` and `peer_id` name disagree as they read
now. It takes what the `allow` of two definitions takes (both content hashes as
`approved_sha256` and `peer_approved_sha256`, a `reason`, and `admin` on the namespace
from the token itself) and refuses on the same terms, in this order:

- 422 `VALIDATION_FAILED` without `peer_id`, and for a peer the row lists in
  `conflict_with`: a marked conflict is settled with `revise`, `contract` or `allow`;
- `resolved: false` when the token holds no `admin` role on the namespace, or either id
  names no live memory of it;
- 422 when either row is no live definition of the whole namespace, when the two share
  no name or say the same, when their `applies_to` tells them apart (different teams
  or products, or periods that share no day: two alternatives are not a disagreement),
  and when no `reason` is given;
- 409 `PRECONDITION_FAILED` with `current_sha256` and `peer_current_sha256` when a hash
  is not the definition's current one;
- 503 `OVERLOADED` with `retry_after_s: 30` while a live replica predates the record
  ([rolling upgrades](../../architecture/rolling-upgrades.md)).

The record is one row of `loom.conflict_allowlist` for the key pair. It holds the two
hashes in `confirmed_sha256_a` and `confirmed_sha256_b` and no content hash, the token's
actor and the reason. While both definitions still serve those hashes,
`memory.definitions.disputes` reads the dispute as `confirmed` and serves the record
under `confirmations`. An edit of either definition ends that: the dispute reads
`suspected` again, and the record is served as not current until it is replaced or
withdrawn.

A confirmation prefers neither definition and settles nothing. It changes no memory,
exempts no write from the conflict check, and is not an exception:
`conflicts.allowlist_list` and a dispute's `exceptions` leave it out. A key pair holds
one row, so a later decision replaces it: a `confirm` of the two definitions writes it
again with the new actor, reason and time, an `allow` of them replaces it with a
decision that both apply (and a `confirm` replaces that decision), and an `allow` that
settles a marked conflict between rows under the same two keys replaces it with an
exception by key. `conflicts.allowlist_remove` with the two keys withdraws it. Erasing
the namespace removes it; erasing a user's data leaves it and its two digests, which
name no user.

### What an exception binds

An `allow` is a decision about two texts. For each pair it records the content hash of
the two values the server read when it settled the conflict, and the write check leaves
a close row out only when the written value and that row's value are those two texts.
A write that restates an allowed text stays exempt. An edit of either memory is judged
again and, when it still conflicts, flagged again; an `allow` of that conflict binds the
pair to the edited texts. An edit that lands between the resolve's read and its pair is
judged again at its next write, because the pair holds the text the server read.

A pair that holds no hash is an exception by key: it applies to any text under its two
keys until an administrator removes it. An `allow` records no hash when:

- both keys start with `definition/`;
- either memory is labelled `high`, whose digest is not kept;
- the allow reaches two rows under one key that hold different text;
- the pair is already an exception by key;
- the pair is bound to other texts that one writer's rows under the two keys still
  hold, or the server could not check that. One exception serves every writer's rows
  under its two keys, so a second pair of texts allowed under one key pair makes it an
  exception by key.

An `allow` binds no pair to a peer that holds no claim: a superseded row, whose value a
later row replaced, or a duplicate. Only the live rows' texts under the peer's key are
read, so a restater allowed against the row that replaced its value is bound to the two
live texts, never made an exception by key by the replaced one.

`conflicts.allowlist_list` serves `bound` on each pair, true for one that applies only
to the texts it was allowed for, and serves no hash. Removing an exception makes the
next write of either memory be checked again. Erasing a namespace removes its
exceptions; erasing a user's data leaves an exception and its digests, which name no
user.

### Disputes on reads

Two live definitions of one name that say different things are no conflict between
rows: no write is flagged, and both stay `active`. `memory.definitions.disputes` lists
them, and a `memory.search` hit that is one of them says so and carries the others
([using retrieved guidance](history-and-provenance.md#using-retrieved-guidance)).
Recency decides nothing between two definitions: neither replaces the other because it
was written later. A dispute is compared inside one namespace, so definitions of one
name in two namespaces are not compared.

A dispute is identified by the names its claims share and is derived at each read, so
writing a definition again or filing a report about one changes the dispute that is
already listed and makes no second one. Each claim carries what its head row holds about
its origin: `actor` (who wrote the current version), `source_class` (how its content
entered memory) and `source_resource_id` (the resource it was lifted from, empty when
none). It also carries `reports`: the open reports that ask for a correction of the text
the claim holds now, each as `report_id`, `kind`, `state` and `updated_at`, the latest
change first and at most twenty, with `reports_incomplete` true when more exist. A
report is listed on a claim when it is about the claim's key in the row saved for the
whole namespace, names the claim's current `content_sha256` and is neither `resolved`
nor `dismissed`; a report about an earlier text of the definition is not listed. An
administrator of the namespace reads every such report and anyone else reads the ones
they filed, as [`knowledge.reports.get`](../../architecture/knowledge-reports.md#reading-reports)
decides it, so a caller who filed none and administers nothing reads the answer of a
namespace that holds no report. A report decides nothing about a dispute: its state,
its order and its counts are the same with and without one. When the reports cannot be
read, the disputes are served with every `reports` empty and `reports_unread: true`.

A correction is requested with `knowledge.reports.submit`, naming the claim as it was
read: `kind: incorrect`, `target_kind: memory`, the claim's key as `target_key`, agent,
user and session `-`, its `version` as `target_version` and its `content_sha256` as
`target_sha256`.

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="curator") as agent:
    page = await agent.conflicts.list(limit=20)
    for row in page["rows"]:
        print(row["memory_key"], row["value"], "vs", row["conflict_with"])
    await agent.conflicts.resolve(
        page["rows"][0]["memory_id"], "revise", reason="plan changed at renewal"
    )
```

### The conflict resolver

With `LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED` on (the default wherever neither
`LOOM_LLM_PROVIDER` nor the provider of `LOOM_CONFLICT_RESOLVER_MODEL` is `fake`), a
leader-only worker judges each write but a `definition` that has a live peer of its type
at cosine 0.60 or more, or was flagged `conflicted`, against up to eight such peers in
one call to `LOOM_CONFLICT_RESOLVER_MODEL` (`gpt-6.1-sol`). Per pair:

- an update it is sure of (confidence 0.98 or more) under `auto_reinforce` (the default)
  or `newest_wins` retires the older row, recorded for Undo (reason `conflict_resolver`),
  when the older row's value was asserted first (to the nanosecond), the two facts are
  not dated the same day and the newer row's source stands at least as high as the older
  row's ([standing](#standing)); otherwise the pair is flagged. Under `manual_review` it
  is flagged;
- a contradiction at 0.95 or more, and an update between 0.95 and 0.98, flag both rows
  for review;
- a compatible pair (elaboration, restatement, related, unrelated) at 0.90 or more has its
  flag cleared;
- anything less sure changes nothing, and so does an update or a contradiction between
  two sessions of the anonymous user `-` (an agent's sessions are separate tasks).

The judge sees when each note's statement holds and which session it comes from.

A write made with a captured credential (a service-account token issued with
`capture_origin` `claude-code` or `codex`) is stamped with that origin and the content hash
it holds for; no request field sets it, a deferred `memory.set_from_messages` keeps the
origin of the token that queued it, and a later revision by another writer, a restore, an
import or a copy into another namespace reads as caller-written. The namespace's `captured_conflict_policy` adds to
the policy above and never holds back what it does. Under `manual_review` (the default) it
adds nothing. Under `resolver_update` the resolver also retires the older of two captured
rows of the same agent and user when it judged an update of the same entity and attribute
at `captured_conflict_confidence` (0.98 by default) or more, where the general policy would
flag the pair or leave it; the order and [standing](#standing) checks above still apply,
and an update between two sessions of the anonymous user still changes nothing. Its record
carries `applied_policy` and both rows' origins.

It also re-checks pairs flagged before it judged them, so a false flag is cleared once (a
definition's flags excepted: it is never judged, only its dead flags released).
An undecided row is judged against no peer it does not flag: with no flag it leaves the
queue without a call, and with flags it is judged against those peers alone. An undecided
peer joins a decided row's judgement only when the row flags it.
A pinned row is never touched, a row that changed since it was judged is left to its
next judgement, and each written version is judged once. A judgement costs about $0.005,
and the resolver spends at most a quarter of a namespace's daily cost cap
(`LOOM_MEMORY_CONFLICT_RESOLVER_CAP_SHARE`), leaving the rest for requests; past it the
namespace waits. The design is in [memory
architecture](../../architecture/memory-architecture.md#the-conflict-resolver).

### The Review queue

The dashboard's Review queue (`<server>/admin/review_queue`, `g r`) lists conflicted pairs and
applies `conflicts.resolve`. Its tabs include **Learnings**
([learnings](./procedures-and-learnings.md#learnings-review-queue)), **Auto-resolved** (below)
and **Exceptions** (the allowlist); [the dashboard](../dashboard.md#the-review-queue) says when
each is shown.

The queue summary and `mentor.brief` report **conflicted rows**, grouped by whether a resolver
judgement is owed, the resolver judged but left the conflict open, or only cosine similarity
flagged the row. A row count is not a count of distinct pairs: a conflict can be linked in both
directions or belong to a larger cluster. The summary separates authenticated plugin captures,
caller-written rows, and rows with unknown provenance. The plugin's SessionStart notice uses the
scoped `conflicts.list` count and links to that namespace's queue.

A row flagged for restating a replaced value says so: "This memory restates the replaced
value of `<key>`", with the row that replaced it as side B, and two decisions. **Both
still hold** (`allow`) returns the row to `active` and allows the pair at the two texts;
**Remove this restatement** (`contract`) tombstones it. Neither writes the row that
replaced the value. A restater that also awaits another decision keeps the usual three
decisions against that peer, with the restatement as a note: deciding the row clears
both flags. A restater whose `conflict_with` the reader's scope cut
(`conflict_with_hidden`), and that no listed row names back, shows the note with no
peer and no decision: the peer cut may be another open conflict, which a decision would
change unseen, so it is decided with a token that reads the whole namespace. The queue
reads the namespace's `memory.restates_flagged` audit rows once per visit; without them,
every row shows the usual view.

**Show resolver suggestions** on the Conflicts tab reads the resolver's recent judgements and
lists the flagged pairs it judged an update of one entity and attribute whose rows still hold
the judged values. An admin accepts a page of them with `conflicts.bulk_accept` (up to 100
pairs). Each pair is settled on its own, as `conflicts.resolve decision=revise` settles it,
and only while both rows hold the revisions the person reviewed and are still flagged against
each other. A pair the resolver would not retire itself (the peer's statement is the newer,
both are dated to one day, the peer's [standing](#standing) is higher, or a person undid a
retirement between them) answers `failed`, as a pinned, high-sensitivity or locked pair does;
a pair that changed or was settled meanwhile answers `stale`.

### Automatic retirements

When Loom retires memories on its own, each path that retired rows records them as
`memory.auto_supersede` audit rows (`reason` in brackets):

- the conflict resolver, for an update it is sure of (`conflict_resolver`);
- `newest_wins` on a key written again (`same_key_newest_wins`), only behind a row of the
  key with the same scope;
- a templated substitution under `newest_wins` (`newest_wins_contradiction`);
- `newest_wins` inside one bulk batch, or behind a repaired single-valued triple
  (`newest_wins_contradiction`);
- a value update (`value_update`);
- a keep in review of a session memory in the writer's own namespace, which retires the
  writer's older rows at its key that the Review page showed it replaces
  (`kept_in_review`).

A write that retires rows through several paths leaves one record per path, and a path
that retires more than 200 rows splits them across several records. A record names each
retired memory, the row it retired behind and the reason; it holds ids, keys and
identity, never value text. On every path listed, a locked or pinned row, or one
already retired since it was read, is left as it is, and so is a row whose source stands
above the source of the row that would retire it. A keep in review is the one exception
to the last rule: it is the writer's decision on rows it was shown, so their standing is
not read.

#### Standing

A memory from a lower-standing source does not retire a higher-standing one on these
paths. The older row stays live, both rows are flagged `conflicted` and cross-linked, and
the pair waits in the Review queue like any other conflict: `conflicts.resolve` settles
it, or a writer revises or deletes the row it names. Both rows are served until then, and
the newer claim is never dropped.

A row's standing is its `source_class`, raised by an attestation (`memory.verify`) that
still binds its content. From highest to lowest:

1. `asserted` and `observed`;
2. `extracted` and `derived`;
3. `imported`;
4. `external`;
5. a class that is unknown or cannot be read.

- An attested row of any class but `external` stands above every unattested row, so an
  unattested write does not retire an attested row of its own class. Attested `external`
  content stands with unattested `extracted` content.
- A `derived` row that would retire another counts no higher than the lowest class among
  the rows it was derived from (its `derived_from` lineage and the classes its own
  earlier versions held). One with no recorded source counts as `derived`; a recorded
  source that cannot be read counts lowest.
- A row whose class cannot be read retires nothing of a known class.
- Rows of equal standing retire as the path's own rules say.

The rule applies only where Loom would retire a row nobody named. A call that asks for
the change itself is not held to it: `memory.update`, `memory.delete`,
`conflicts.resolve`, `memory.dedup_resolve`, `memory.consolidate` and `memory.restore`
act whatever the rows' sources.

Each refusal leaves a `memory.auto_supersede_refused` audit row with `reason`
`lower_standing_successor`, the `path` that refused (the retirement reason it would have
recorded), and `kept`: the rows left live with the row each would have retired behind,
as ids, keys and identity, never value text. A row already under review beside that row
is not recorded again. The conflict resolver's own audit row carries the same `reason`
on the pair.

Only a refused templated substitution changes what the write answers: `conflict`, not
`refines`, with the rows left live as its `peers` (a peer that did retire is not
listed). A refusal on any other path is settled after the write's verdict. A write
whose same-key retirement was refused, or a `memory.bulk_set` whose pair inside the
batch was refused, answers the verdict and `status` the row was written with, and its
`conflicted` list does not name the key; the pair shows in the Review queue, on a read
of either row and in the audit row.

A row is listed once a re-read after the write finds its superseded version at the head;
one a later write overtook is not. One the re-read could not see is listed with
`unconfirmed`: a write's result never counts it among the rows it retired, recall is
left as it was, and `loom reconcile-status` finds and mirrors any divergence. A point
write (`memory.set`, `memory.update_by_id`) writes its record and closes the retired
rows' graph facts before it answers, and a record that fails is owed to the projection
repair, which writes it once; the conflict resolver writes its own after the retirement,
owed the same way.

[`memory.auto_retirements`](../../reference/operations/memory.md#memoryauto_retirements)
lists the records of the last 30 days (or since `since`), one row per retired memory,
newest record first: its ids, keys and identity, the reason, `unconfirmed` and the
conflict resolver's `judge_*` fields. A token narrowed to one session, or to its own user
without a pin, is refused, since the op takes no `user_id` or `session_id`; any other token
pinned to one user (`read_user_id`) gets only that user's rows. A page holds about `limit` rows (50 by
default): a record is never split across pages, and one whose rows the read scope leaves
out still moves `next_cursor`. `memory.statuses` reads which retirements still stand.

#### The Auto-resolved tab

The Review queue's **Auto-resolved** tab lists the last 30 days through
`memory.auto_retirements`, 50 retired memories a page. Each row says why in words: a row a
keep in review retired reads "Replaced by a session memory kept in review", and the Audit
log's line for its record says the same. A row the re-read could not
confirm is marked "may not have taken effect". To mark rows already restored, the tab
reads up to 2,500 `memory.unsupersede` records (5 pages of 500) back to the oldest
retirement it shows. Past that, an older row still offers Undo: undoing a row an Undo
already restored shows it restored, and one written or retired since shows "Changed
since". A row shows as restored only while
`memory.statuses` reads it no longer retired behind that memory, so the record of an
Undo whose restore failed still offers Undo, and so does a row whose state could not be
read: a repeat Undo of a restored row answers restored.

#### Undo

The tab's Undo calls `memory.restore` with `if_superseded_by`: the row comes back, and
`memory.unsupersede` is recorded, only while it is still retired behind the memory the
record names; a row deleted, revived or retired again since shows "Changed since". When
the record cannot be written, the Undo fails and nothing is restored. When the restore's
answer is lost (503, outcome unknown), retrying the Undo finishes it and answers
restored. It comes back `active`, or `conflicted` when it was under review when it
retired: it still lists its peers, as they list it. A retired duplicate comes back
`duplicate` while its original is still served, and `active` once it is not.

The Undo holds the key's write lock from its read of the row to its insert, as a
conditional write (`if_match_sha256`) and every conflict resolver write do: a
conditional revision or a resolver write made meanwhile lands first and the Undo shows
"Changed since", or waits for the Undo. An unconditional write takes no lock, and the
later of the two wins. When another conditional write holds the lock past its wait, the
Undo answers 409 PRECONDITION_FAILED ("this memory is being written right now; retry the
Undo"), and under the ClickHouse authority, while the lease store (Keeper) does not
answer, 503 BACKEND_UNAVAILABLE. Under the Postgres authority the lock holds within one
process: a write on another replica does not wait for the Undo, which commits only over
the row it read and answers 503 ADMISSION_CONTENDED when another write landed on the key
after that read. Retry any of them.

An Undo opens again the graph facts the restored row still holds (see the
[entity graph](../entity-graph.md)). The resolver does not retire the row behind the same
memory again, or flag the pair, while the row holds the value it had at the Undo and the
other memory's value predates it; a new value of either is judged afresh.

#### Restore from the memory inspector

The memory inspector's **Restore** on a superseded row sends `only_if_superseded`, and
`if_superseded_by` when it can see the successor: a read narrowed below the namespace
shows none for a successor outside its scope, and either way a delete since is never
undone. When it finds nothing to restore, the inspector re-reads the row and shows it as
it is now. Either way the list behind the drawer is refreshed, even if the drawer has
moved to another memory; a failed re-read is reported and leaves the restore's own
message standing. A restore that answers after the drawer has moved to another memory or
closed is still reported, with its key named, and leaves the drawer on the memory it
moved to; if the drawer has come back to the restored memory, it re-reads the row.

## Duplicates

A duplicate is the same fact in other words. It is stored with `status='duplicate'` and
`duplicate_of` pointing at its canonical. `memory.search` puts the canonical in the
duplicate's slot, `memory.list` skips duplicates, and `memory.get` names the canonical in
`canonical_key` (`follow=true` serves it). `include_duplicates=true` shows them.

| Operation                          | Role   | Does                                                                                                                                                                                                      |
| ---------------------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.dedup_list`                | admin  | Clusters of one canonical and its duplicates.                                                                                                                                                             |
| `memory.dedup_resolve`             | admin  | `keep_canonical`, `keep_duplicate` or `keep_both` for one pair, named by the `canonical_id` and `duplicate_id` that `memory.dedup_list` returns; `confirm_canonical_key` repeats the canonical row's key. |
| `memory.dedup_collapse`            | writer | Every pair of a namespace (or key `prefix`) onto its canonical; no LLM; `dry_run` by default.                                                                                                             |
| `memory.resolve_orphan_duplicates` | writer | Re-activate duplicates whose canonical is gone; `dry_run` to preview.                                                                                                                                     |
| `memory.consolidate`               | writer | LLM-merge clusters of near-duplicates into one canonical each; `dry_run` previews at the same LLM cost.                                                                                                   |
| `memory.consolidate_apply`         | writer | Write the clusters chosen from a `memory.consolidate` `dry_run`, each as previewed and named by its `cluster_hash`; no LLM call.                                                                          |

`keep_both` only clears the duplicate's tag, so a later write can flag the pair again.
`memory.consolidate` makes one LLM call per cluster, skips rows younger than
`min_age_seconds` (default one hour), and records lineage ([history and provenance](./history-and-provenance.md#lineage)).
A `dry_run` call makes the same LLM call per cluster, writes no memory and records no
consolidation run. A merging call asks the model again, so its merges can differ from the
preview.

`memory.consolidate` leaves alone a cluster one of whose keys a
[required regression suite](../../architecture/regression-suites.md#a-batch-write) covers:
it asks the model nothing for it, in a `dry_run` too, counts it in
`clusters_checks_required` and, outside a `dry_run`, records a consolidation run with
`status: skipped` and the reason `checks_required: a required regression suite covers
<key>`. When the model names a summary key such a suite covers, the write is refused: the
cluster is recorded as `failed` with the reason `checks_required`, counted in
`clusters_checks_required` and in `clusters_failed`, and its memories stay as they were.

To merge only the clusters a person read, preview with `dry_run`, choose, and send the
chosen entries of `consolidated` to `memory.consolidate_apply` as they were answered, with
the preview's `agent` and `user_id`. Each previewed entry carries a `cluster_hash` and its
`members`: the key, id and content hash of each memory and the first 600 characters of
its text (`value_truncated` marks a longer one). The apply asks no model. It writes the
previewed summary and retires the members as a merging call does, with one embedding call
for each summary, and records a consolidation run with no model and no tokens. A request
holds at most 50 clusters, and each is answered with a `status`:

| `status`          | `reason`                                                                   | Meaning                                                                                                                                                                                                 |
| ----------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `applied`         | none, or `members_left_live`                                               | The summary is stored at `canonical_key` and the keys in `retired_keys` are retired. With `members_left_live`, a member changed while the summary was written and stays beside it.                      |
| `already_applied` | none                                                                       | An earlier call stored this summary and the members are gone. Nothing is written, so a resend after a lost answer is safe.                                                                              |
| `skipped`         | `changed`                                                                  | The hash does not verify (an edited text, key or member, or a preview made for another namespace, agent or user), or a member was edited, deleted, pinned, locked, put under review or labelled `high`. |
| `skipped`         | `unsafe_merge`                                                             | The previewed text drops a date, quantity, identifier, name or negation a member states now.                                                                                                            |
| `skipped`         | `checks_required`                                                          | A required regression suite covers one of the cluster's keys.                                                                                                                                           |
| `skipped`         | `not_reached`                                                              | The call starts no cluster after 30 seconds. Send these clusters again.                                                                                                                                 |
| `failed`          | `blacklisted`, `key_taken`, `embed_failed`, `forgotten`, `checks_required` | The summary could not be written. The members stay as they were and a `failed` run records the reason.                                                                                                  |

A skipped cluster writes nothing and records no run: preview again to merge what the
memories hold now. An edited merged text is never applied, since the hash binds the text
the model wrote. A resend of a call that ended after it stored a summary and before it
retired the members retires the ones still as previewed and writes no second summary.
While one apply runs for a namespace, agent and user, a second answers 503 with
`retry_after_s`.

## Refusal: the blacklist

`blacklist.add(pattern, scope)` registers a pattern no write may store. `memory.set` and
`memory.update` answer 422 `BLACKLISTED` with the `pattern_id`, scope and reason. The
bulk and extraction paths skip the entry and count it.

A value its writer deleted is refused without a pattern
([delete is not erase](./retention-and-erasure.md#delete-is-not-erase)). `memory.set` and
`memory.bulk_set` answer 422 `VALIDATION_FAILED` with `reason: "forgotten"` for a value
that is, or contains, the deleted one. An extraction skips such a fact:
`memory.set_from_messages` lists it in `refused` with the verdict `forgotten` and writes
the other facts.

A copy rule's run writes copies, not `memory.set` writes
([run a rule](../namespaces-and-sharing.md#run-a-rule)). Each copy passes the blacklist
(the memory is `refused` with `blacklisted`), the refusal of a deleted value (`refused`
with `removed`), the hold of an unfinished erasure, the review fence and the lock on a row
it would replace (`refused` with `held`). It does not pass conflict surfacing, duplicate
detection or the pinned-peer check: the copy is a proposal, and the administrator who
accepts it judges it against what the namespace holds.

| Field          | Values                                                                             |
| -------------- | ---------------------------------------------------------------------------------- |
| `pattern`      | Up to 4,096 characters.                                                            |
| `pattern_type` | `substring` (default, case-sensitive) or `regex`.                                  |
| `scope`        | `namespace` (default), `org` (needs org admin) or `global` (needs platform admin). |
| `reason`       | Stored on the pattern and returned with every refusal.                             |
| `sweep`        | Also tombstone the live rows the pattern already matches.                          |

On `memory.set`, `memory.update` and the bulk and extraction paths, a pattern is matched
against the value as stored, which is its JSON text, not the text the writer sent. A
string value sits inside double quotes there. A character outside ASCII is
stored as its `\uXXXX` escape in lowercase hex (`é` is `\u00e9`), a double quote as
`\"`, a backslash as `\\` and a line break as `\n`. The substring `café` therefore
does not match there, and `caf\u00e9` does; a JSON request body escapes that backslash once more
(`"pattern": "caf\\u00e9"`). A regex is matched against the same text: it escapes the
backslash (a lone `\u` is refused as an invalid pattern; write `caf\\u00e9`),
and it anchors the start of a string value on the quote (`^"secret`, not `^secret`). A
substring pattern is case-sensitive; a regex takes `(?i)`.

`observe.record` and `decision.record` check other text. An observation's narrative holds
a string tool input, output or error as sent and any other value as its JSON text, and a
decision's fields are checked as plain text. In plain text `café` matches and `caf\u00e9`
does not, so a pattern for a non-ASCII word, a quote or a line break is added in both
spellings.

`blacklist.add` is a writer op and an MCP tool (`loom_blacklist_add`), so an agent can
honour "never remember my home address" inside the conversation. A token bounded to one
user (`read_scope` `own_user` / `own_session`) gets `AUTH_INSUFFICIENT` on every
`blacklist.*` op: a pattern refuses every user's writes in the namespace.

A regex is at most 256 characters, is RE2 syntax (no backreferences or lookaround, `\z`
rather than `\Z`) and compiles to at most 300 RE2 instructions (a long non-ASCII literal
can exceed that: use a substring pattern for it), and a scope's regexes together compile
to at most 3,000. It runs on RE2, in time linear in the value, on writes and in the sweep
alike. On a write it runs on four threads per process of its own, off the event loop; one
org holds at most two of them at once, so one busy org leaves half the threads to the
others, and a write that waits more than 5 seconds for one is refused with 503
`OVERLOADED`, never stored unchecked. Once the bytes one request writes (a bulk write's
entries together) times the instructions of the regexes that apply pass 250 million, a
further value is refused as `BLACKLISTED` with an empty `pattern_id` and a reason saying
it is too long to check, unless a substring pattern matches it: send it in a smaller
request, or, when the value alone is past the budget (the reason says so), shorten it. In
a `memory.bulk_set`, every later entry of its key is refused the same way
(`blacklist_unchecked`), even one that would fit, so sending them again in order leaves
the key at its last value; a caller that does not send them again keeps the key's earlier
value. The server sends none again itself, since the budget bounds one request's work:
`memory.set_from_messages` lists such facts in `refused` and `memory.import` in its
results, for the caller to send again. The Python SDK sends the coalesced sets refused
this way again, in order, in batches the size of what the last request checked, and one
still unchecked at the front of a request as a `memory.set` alone.

| Operation          | Role   | Does                                                                              |
| ------------------ | ------ | --------------------------------------------------------------------------------- |
| `blacklist.add`    | writer | Register a pattern; optionally sweep existing rows.                               |
| `blacklist.list`   | viewer | Effective patterns for the namespace, including org and global, with `hit_count`. |
| `blacklist.sweep`  | writer | Continue a sweep for an existing `pattern_id`.                                    |
| `blacklist.remove` | admin  | Remove a pattern.                                                                 |

**Sweeping existing rows.** `sweep=true` tombstones matching live rows, up to 5,000 per
call; `swept_truncated=true` means call `blacklist.sweep(pattern_id)` again. Each sweep
leaves one `loom.memory_drops` row, so `loom drops` shows what it removed. The sweep runs
in ClickHouse with RE2, the engine the write path uses.

```bash
curl -sX POST http://localhost:7777/v1/blacklist.add \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local",
       "pattern":"\\b\\d{3}-\\d{2}-\\d{4}\\b","pattern_type":"regex",
       "reason":"never store national id numbers","sweep":true}'
```

**Across replicas.** Each replica caches the patterns in process. Adding or removing one
bumps a one-row version watermark (`loom.blacklist_version`); replicas poll it every
`LOOM_BLACKLIST_VERSION_CHECK_INTERVAL_SECONDS` (2 s), with a hard cache TTL
(`LOOM_BLACKLIST_CACHE_TTL_SECONDS`, 300 s). For up to one interval, another replica can
still accept a newly refused value. Under the Postgres authority a write that captures
policy generations learns of a change from them, and its commit refuses one that moved
since ([storage authority](../../architecture/storage-authority.md)). It reads no
watermark, so a change whose generation bump failed reaches it within the cache TTL.

The dashboard's Guardrails page (`<server>/admin/guardrails`) and the **Never save**
section of Settings (`<server>/settings?tab=memory`) manage patterns. The add form's
**Match as** adds a pattern as **Contains text** (`substring`, chosen when the form opens
and after each add) or as **Regular expression** (`regex`), and each listed pattern names
its type in the same words. The patterns Settings suggests are regular expressions, and
choosing one sets that type. Two notes under the form state the matching rule above: text
matches wherever it appears, capitals included; a regular expression is RE2 syntax of at
most 256 characters; and a pattern is matched against the value as stored, its JSON text.
Each pattern's **Delete matches** runs the sweep. Refusing is not erasing: to remove a
person's data, use [erasure](./retention-and-erasure.md#erasure).

## Settings

| Setting                                           | Default                                                               | Effect                                                                                               |
| ------------------------------------------------- | --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `LOOM_CONFLICT_THRESHOLD`                         | 0.85                                                                  | Fallback conflict cosine; 1.0 disables flagging.                                                     |
| `LOOM_DUPLICATE_THRESHOLD`                        | 0.97                                                                  | Fallback duplicate cosine.                                                                           |
| `LOOM_ADAPTIVE_THRESHOLDS`                        | true                                                                  | Calibrate both thresholds from the live embedder.                                                    |
| `LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED`           | true unless the LLM provider or the resolver model's provider is fake | The background conflict resolver; an explicit value wins. Without its model's key, writes wait owed. |
| `LOOM_CONFLICT_RESOLVER_MODEL`                    | gpt-6.1-sol                                                           | The resolver's judge.                                                                                |
| `LOOM_MEMORY_CONFLICT_RESOLVER_MIN_SIMILARITY`    | 0.60                                                                  | Lowest cosine that marks a write and joins its cluster.                                              |
| `LOOM_MEMORY_CONFLICT_RESOLVER_RETIRE_CONFIDENCE` | 0.98                                                                  | An update retires its predecessor (`auto_reinforce`, `newest_wins`) at this confidence.              |
| `LOOM_MEMORY_CONFLICT_RESOLVER_FLAG_CONFIDENCE`   | 0.95                                                                  | An update or a contradiction flags the pair (or retires, as above) only at this confidence.          |
| `LOOM_MEMORY_CONFLICT_RESOLVER_CLEAR_CONFIDENCE`  | 0.90                                                                  | Below it nothing changes; at it a compatible pair clears.                                            |
| `LOOM_BULK_CONFLICT_CHECK_MAX_ENTRIES`            | 200                                                                   | Entries per `memory.bulk_set` checked; 0 = none.                                                     |
| `LOOM_BLACKLIST_VERSION_CHECK_INTERVAL_SECONDS`   | 2.0                                                                   | Cross-replica pattern refresh bound.                                                                 |

See the [configuration reference](../../reference/configuration.md#conflict-detection).

## Limits

- **A conflict is a flag, not a refusal.** Both rows are served until resolved, inside the
  search's bound on the rows of one key (`LOOM_MEMORY_SEARCH_PER_KEY_CAP`): of a key with
  more ranked rows than the bound, the best-ranked keep their places and, with a bound
  above 1, the newest row the search ranked takes the last of them when rank alone leaves
  it out. A place past `top_k`, and the key's other rows, are on later
  [pages](./search-and-ask.md#paging). A reader should prefer the later `valid_at`, or
  ask.
- **Standing compares sources, not truth.** A true correction from a lower-standing
  source waits for review beside the row it corrects. When the rows `memory.ask` read
  hold two `active` fact rows that state one single-valued attribute of one subject in
  the same words with two short values, it answers from the later-written row whatever
  their sources. A row the read did not serve takes no part, and a flagged pair is left
  as it is.
- **Fake embedders give string-similarity verdicts.** A checkout's fake embedder does not
  model meaning. With adaptivity off, re-bench the fallback thresholds after changing
  the embedder.
- **`conflicts.resolve` is admin**, but for a workload trust's agent on its own
  namespace. Any other writer settles its own contradiction with `memory.update` on the
  peer the `next` hint names.
- **A pattern matches values, not keys**, and a substring pattern is case-sensitive. On
  `memory.set`, `memory.update` and the bulk and extraction paths it reads the value's
  stored JSON text, so a non-ASCII character, a quote or a line break in the value is
  matched by its escape there. An observation's string tool fields and a decision's
  fields are matched as plain text ([the blacklist](#refusal-the-blacklist)).
