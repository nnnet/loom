# Writing memory

A memory is one claim stored under a key in a namespace. Each write is judged against the
namespace's existing facts before it lands, and the response carries the verdict: clear,
merge, duplicate, conflict or rejected. The verdicts and conflict policies are in
[conflicts and refusal](./conflicts-and-refusal.md); the model is in
[memory concepts](../../concepts/memory.md); the server internals are in
[memory architecture](../../architecture/memory-architecture.md).

## Choosing the operation

| You want to                                           | Operation                       | Notes                                                                           |
| ----------------------------------------------------- | ------------------------------- | ------------------------------------------------------------------------------- |
| Save a fact                                           | `memory.set`                    | The default. Idempotent on (identity tuple, `memory_key`).                      |
| Save many facts in one call                           | `memory.bulk_set`               | Up to 1,000 `entries`; per-entry verdicts. Not an MCP tool.                     |
| Let the server decide what a transcript taught        | `memory.set_from_messages`      | See [extraction](./extraction.md).                                              |
| Save a standing fact that later writes cannot replace | `memory.pin`                    | Same input as `memory.set`.                                                     |
| Correct a fact you found through search or ask        | `memory.update`                 | Resolves the key namespace-wide; keeps a pin.                                   |
| Correct one exact row by id                           | `memory.update_by_id`           | Addressed by `(org, memory_id)`.                                                |
| Correct what a fact says about a past period          | `memory.amend`                  | Keeps the current text; see [amend or update](#amend-or-update).                |
| Change only the expiry                                | `memory.touch`                  | One key or up to 1,000 `memory_keys`; value untouched.                          |
| Retire a fact                                         | `memory.delete`                 | Tombstone and permanent refusal of the removed value.                           |
| Rename a key and keep the old one readable            | `memory.move`                   | `keep_redirect` (default true) leaves a redirect.                               |
| Guard a row against edits or deletion                 | `memory.lock` / `memory.unlock` | Unlock is admin.                                                                |
| Apply one change to many existing rows                | `memory.apply`                  | Dry run by default; the write names the previewed rows.                         |
| Clear an agent's or a user's rows                     | `memory.clear`                  | Admin; needs `confirm_subject`.                                                 |
| Import a curated Markdown file section by section     | `memory.import_curated`         | One memory per heading at `heading_level` (default 2).                          |
| Import facts another memory system already distilled  | `memory.import`                 | Up to 200 `entries`; see [importing](#importing-from-another-memory-system).    |
| Mark a candidate fact as wrong                        | `memory.reject`                 | Keeps it from being re-extracted.                                               |
| Try a fact out before it is served                    | `memory.set(proposed=true)`     | See [proposals](#proposals).                                                    |
| Store a row with exact typed fields                   | `memory.record.write`           | See [typed records](#typed-records).                                            |
| Store a document                                      | `knowledge.add`                 | Not a memory; see [knowledge](../knowledge.md).                                 |
| Park scratch state (a cursor, a lease)                | `working_memory.set`            | Not embedded or ranked; see [working memory](./working-memory-and-profiles.md). |
| Learn when a namespace's memory changes               | `webhook.register`              | Admin; see [change webhooks](#change-webhooks).                                 |

Each op is `POST /v1/<op>`, an SDK method, and, where exposed, the MCP tool
`loom_<op with dots as underscores>`. The [operations reference](../../reference/operations.md#memory)
lists roles and MCP toolsets.

## Keys and values

- **One fact per key, and a readable key.** Shape it `<scope>/<kind>/<id>`
  (`deploy/window/prod`). The key is how a later write revises the fact and how
  `memory.get` reads it. Search also uses key words as a tie-break (unless
  `LOOM_MEMORY_SEARCH_KEY_MATCH_MODE=off`). `namespace.audit` reports hash or UUID keys (`hash_keys`).
- **A revision rewrites the same key.** The prior version stays in history. A new value
  under a fresh key leaves two live claims for the conflict check to flag.
- **The value is the claim, in plain text.** `value` takes any JSON value, but recall
  embeds only the first 1,200 characters of its text. Put facets in `tags` and named
  things in `entities`.

The write succeeds whatever the shape. `advisories` names a shape recall cannot reach:

| Advisory       | Cause                                                                                    | Fix                                                                   |
| -------------- | ---------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| base64         | The value is base64-encoded bytes.                                                       | Send the text.                                                        |
| double-encoded | A JSON object serialized inside a JSON string (`json.dumps` twice).                      | Send the object, or a plain-text claim with facets in `tags`.         |
| oversized      | The serialized value is longer than `LOOM_MEMORY_VALUE_ADVISORY_CHARS` (default 30,000). | Write the claim as the value and put the document in `knowledge.add`. |

**Documents go to knowledge.** A value past a couple of kilobytes is usually a document.
Long values are split into verbatim chunks (`chunks_written`): any value whose stored JSON
runs past the 1,200-character excerpt it is embedded by, less its ` (#<key>)` suffix, which
a non-ASCII text reaches at about 200 characters, since each such character is stored as a
six-character escape. A knowledge document is chunked on its headings and searched with its
section. Store the document in [knowledge](../knowledge.md) and one short claim in memory.

**Size limits.** No fixed value cap. The request body is capped by `LOOM_MAX_REQUEST_BYTES`
(32 MiB, 413 `PAYLOAD_TOO_LARGE`). A `value` argument nests at most 100 arrays and objects
inside one another; a deeper one is refused with 422 `VALIDATION_FAILED` naming the argument
([nesting](../../reference/http-api.md#request)). The bound counts from the argument, so a
value inside the `entries` of `memory.bulk_set` or `memory.append_batch` nests at most 98,
and each dot in an object's key counts as a level, since the store holds a dotted key as a
path.
A caller may set `char_limit` on a row (422 `CHAR_LIMIT_EXCEEDED`); it persists for later
writes and is not offered to MCP clients.

**Memory types.** `memory_type` (default `semantic`) decides whether a row is embedded and
searched. `episodic` and `profile` rows are not embedded and never appear in
`memory.search`. A `procedural` write that is not a procedure body is stored as
`semantic` (`retyped_from`). A `sensitivity="high"` row, or one detected as high (a
credential, card number, SSN or stated PIN), is never embedded and is readable by key
only. The full table is in [memory concepts](../../concepts/memory.md).

## What a write returns

`memory.set` returns `memory_id`, `version`, `content_sha256` and `status`, plus:

| Field              | Meaning                                                                                                                                                                                                                                                                                                 |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `conflict_verdict` | The verdict ([table](./conflicts-and-refusal.md#verdicts)). Empty when no check ran.                                                                                                                                                                                                                    |
| `peers`            | Rows the verdict was reached against, closest first, at most five: key, 200-character excerpt, similarity.                                                                                                                                                                                              |
| `next`             | A hint naming the call to make, such as `memory.update(memory_key=...)` on a conflict.                                                                                                                                                                                                                  |
| `noop`             | True when nothing was written: a merge or a dry run.                                                                                                                                                                                                                                                    |
| `merged_into_key`  | On a merge, the key that already holds the fact. Your key holds no row.                                                                                                                                                                                                                                 |
| `advisories`       | What the writer should know about the write, one line each: value-shape advice, and `review_required: ...` when [the review rule](#the-review-rule) stored the write as a proposal.                                                                                                                     |
| `degraded`         | What this write fell back on or left out (a provider, a store read or a gate), each `source: effect (kind)`, or the advisory `memory.search: namespace_over_scan_ceiling` ([search cost per tenant](../../architecture/failure-and-recovery.md#search-cost-per-tenant)); absent when nothing was noted. |

- `dry_run=true` runs the full check and writes nothing: no row, embedding or audit hash.
- A write under a `run_id` that canonically matches a peer from another run is stored as
  a `duplicate`, not merged, so run-scoped reads find it.
- `memory.bulk_set` reports per entry in `written[]` and in the lists `merged`,
  `duplicates`, `conflicted`, `rejected_pinned`, `skipped_pinned` and `skipped_locked`.
  A blacklisted entry is skipped. Entries past `LOOM_BULK_CONFLICT_CHECK_MAX_ENTRIES`
  (200) are written unchecked and counted in `unchecked`. A batch that stored a row carries
  the `degraded` advisory `memory.search: namespace_over_scan_ceiling` when its namespace is
  past the scan ceiling, as `memory.set` does.
- An entry whose text a
  [required regression suite](../../architecture/regression-suites.md#a-batch-write) holds
  is left out and the rest of the batch is written: its result has `version: 0` and
  `conflict_verdict: checks_required`, and `skipped_checks_required` lists it with
  `memory_key`, `suite`, `revision`, `state`, the counts `passed`, `failed` and
  `unavailable`, and `content_sha256`. Once an administrator of the namespace records
  passing results for that hash with `knowledge.suites.submit_results`, the same entry is
  written. A pinned or locked key is reported as such first. `memory.append_batch`
  leaves nothing out: it answers 409 `CHECKS_REQUIRED` for the whole call.
- Under [the review rule](#the-review-rule), a batch from a writer who is not a person
  answers each entry on its own: `proposed` lists the keys stored as a proposal and
  `skipped_review_required` the keys that hold a fact, whose results have `version: 0`
  and `conflict_verdict: review_required`.

## The checks, in order

The first refusal ends the call.

1. **Unknown arguments.** An unknown key is named in `ignored_args` (with `did_you_mean`).
   On a write, a close match to a real field is refused with 422 `UNKNOWN_ARGUMENT`, so
   `tag` for `tags` does not store an untagged row.
2. **Guards on the existing row.** A byte-identical value passes and reinforces the row.
   A changed value meets the lock (423 `LOCKED`) and then the pin (409 `PINNED_CONFLICT`).
3. **Value gates.** `char_limit` (422 `CHAR_LIMIT_EXCEEDED`), then the blacklist (422
   `BLACKLISTED`, see [refusal](./conflicts-and-refusal.md#refusal-the-blacklist)).
4. **Content-hash precondition.** `if_match_sha256` (409 `PRECONDITION_FAILED`).
5. **Conflict verdict** against active peers of the same type.
6. **Independent review**, in a namespace whose `review_policy` is `independent`
   ([the review rule](#the-review-rule)), for a writer who is not a person. After the
   precondition, a `memory.set` over a key that holds a fact answers 409
   `KEY_HOLDS_FACT`; a new key is stored as a proposal. At the commit, new shared text
   on any other route answers 403 `AUTH_INSUFFICIENT` with `reason: "review_required"`.
7. **Required regression suite**, at the commit. New text under a key a
   [required suite](../regression-suites.md#require-passing-results) covers needs
   satisfied checks for that exact text (409 `CHECKS_REQUIRED`); a write that stores no
   new text (a pin of the same value, a tag, a delete) is not held. When the suites
   cannot be read, a write of new text answers 503 `BACKEND_UNAVAILABLE`.

`CHECKS_REQUIRED` names the content hash of the refused text in `detail.held` and in its
message. There are two ways through:

- A pipeline whose token is an administrator of the namespace sends the write, reads the
  hash from the refusal, runs the suite's cases for the text, records the outcomes with
  `knowledge.suites.submit_results` under that hash, and sends the same write again.
- A writer without that role hands the text and the hash to an administrator of the
  namespace, who records the results; the writer then sends the same write again.

Every write that creates or changes memory leaves one hash-only row in the audit log (key,
id, content hash, actor, source class, verdict; never the value). See
[audit](../observability/audit.md).

### The review rule

A namespace whose `review_policy` is `independent`
([registering a namespace](../namespaces-and-sharing.md#registering-a-namespace)) serves
new shared memory only once a person wrote or accepted it. The rule is off by default,
and with it off no write is changed or refused by it.

- **Who is covered.** The writer of the request: a service account, a pipeline, a
  `loom` command and a call with no identity are not a person. A job a person's request
  queued writes as that person; one a service account queued, and a worker's own pass,
  are covered. The `actor` stored on a row never decides: it names the row's first
  writer.
- **What is covered.** A row the whole namespace is served: no `user_id`, no
  `session_id`, status `active` or `conflicted`, not deleted. A write under a `user_id`
  or a `session_id` is stored as before, and so is a proposal (`proposed: true`), which
  serves nothing until a person accepts it.
- **What `memory.set` answers.** A covered write is stored as a proposal, as a write
  that sends `proposed: true` is:
  - A key that holds no accepted fact: the row is stored with `status: "proposed"` and
    is served once an admin accepts it ([proposals](#proposals)). The answer's
    `advisories` begin with the line "review_required: This namespace requires
    independent review: the write is stored as a proposal and is served after an admin
    accepts it." A client matches the line by its code, the text before the first
    colon. A second write of the key revises the same proposal.
  - A key that holds an accepted fact under any identity of the namespace: 409
    `KEY_HOLDS_FACT` with the message "The key holds an accepted fact and this
    namespace requires independent review. Prepare a correction
    (`knowledge.corrections.open`) for an admin to accept." The fact is unchanged. A
    lock, a pin and a failed `if_match_sha256` are answered first.
  - A restatement of the value the key serves, or of a row marked a duplicate of
    another, is stored as with the rule off, with no advisory. A restatement of a
    pending proposal stays a proposal.
  - A `merge` or a `duplicate` verdict answers as with the rule off, with no advisory:
    neither adds served text.
  - `dry_run=true` answers the same and stores nothing: the 409 over a fact, else the
    verdict with the advisory line and an empty `status`.
  - `citations` go with a write that sends `proposed: true` itself, as in any
    namespace.
- **What `memory.bulk_set` answers.** Each entry on its own, after the checks every
  batch runs first (an unchanged restatement, a pinned or locked key, the blacklist):
  - An entry over a key that holds an accepted fact is not written: its result has
    `version: 0` and `conflict_verdict: review_required`, and
    `skipped_review_required` lists the key.
  - Every other entry is stored as a proposal and its key is listed in `proposed`. The
    conflict check runs for it: a `merge` stores nothing, a `duplicate` is stored as a
    duplicate and is not in `proposed`, and a contradiction is recorded on the proposal
    alone, for the admin who accepts it. The entry answers `conflict` and its key is
    also in `conflicted`, in a `newest_wins` namespace too: a proposal replaces no
    fact.
  - A [required regression suite](../regression-suites.md#require-passing-results)
    holds no entry of the batch: a proposal is not served, and the suite is met when an
    admin accepts it ([proposals](#proposals)).
  - The batch changes no row but its own: it retires, supersedes and flags no other
    row, links no value update (`value_updates_linked` is 0), and its proposals are
    not announced to webhooks.
  - `dry_run=true` answers the same lists and stores nothing.
- **What an extraction and an import answer.** Both write through the bulk write:
  [extraction](./extraction.md#under-the-review-rule) lists the proposals in `proposed` and
  the skipped keys in `refused`, and an
  [import](#importing-from-another-memory-system) answers `written` with the reason
  `proposed`, or `refused` with the reason `review_required`.
- **What is refused whole.** New served text on any other route:
  `memory.update_by_id` that changes the value, `memory.restore`, `memory.move`, whose
  old key would serve nothing while its new key waited as a proposal, and
  `memory.append_batch`, which never splits a request. The call answers 403
  `AUTH_INSUFFICIENT` with `reason: "review_required"` and this message, and stores
  nothing of its batch: "This namespace requires independent review: a service account
  or a pipeline cannot change shared memory here. Prepare a correction for an admin to
  accept, or have a person make the change."
- **What is refused before any write.** An op that decides what the shared scope serves
  answers the same 403 to a writer who is not a person and writes nothing:
  `memory.promote`, `learnings.review` with `decision: "promote"`, `conflicts.resolve`
  when the row or a peer it settles is shared, `namespace.guide_set`,
  `namespace.rollback`, `namespace.restore` into a namespace that exists, and
  `memory.consolidate` with no `user_id`, whatever its `session_id`: a merge reads every
  session and writes its summary under none. A dry run of `namespace.rollback` and of
  `memory.consolidate` is refused too.
- **What is not.** A rewrite that keeps the text its key serves: a pin, a usage count, an
  expiry, a lock, a `conflicted` mark, a supersession, a delete. A demotion and a
  delete stay allowed: they remove shared content and add none. Documents, skills and
  rows under a `user_id` or a `session_id` are outside the rule.

Every route that can add content to the shared scope, and what it answers a writer who
is not a person where the rule is on:

| Route                                                                                                                                                                                                                                                                     | Answer                                                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.set`, `memory.pin` with a value, `memory.import_curated`, `decision.record`, `decision.outcome`, `procedure.add`, `procedure.evolve`, `procedure.revise`, `procedure.fork`, `profile.set`, `profile.append`, `profile.replace`, `question.answer`, `run.complete` | Stored as a proposal; 409 `KEY_HOLDS_FACT` over a key that holds an accepted fact.                                                     |
| `memory.user_corrections.accept`                                                                                                                                                                                                                                          | Stored as a proposal and answered 200 `proposed`; a held team key or a refused write answers 200 with its code in `reason`.            |
| `memory.bulk_set`, `memory.import`, `memory.set_from_messages`, `memory.extraction_retry_mine`                                                                                                                                                                            | Each entry on its own: a proposal, or skipped over a key that holds an accepted fact.                                                  |
| `memory.update`, `memory.update_by_id`, `memory.amend`, `memory.append_batch`, `memory.move`, `memory.restore`, `memory.copy_to`, `memory.cross_promote`, `memory.consolidate_apply`, `memory.dedup_resolve`, `memory.resolve_orphan_duplicates`, `observe.record`        | 403 `review_required` when the write would serve new shared text; nothing of its batch is stored.                                      |
| `memory.promote`, `learnings.review` with `decision: "promote"`                                                                                                                                                                                                           | 403 `review_required`; the shared tier is unchanged and the candidate stays pending.                                                   |
| `conflicts.resolve`, `conflicts.bulk_accept`                                                                                                                                                                                                                              | 403 `review_required` when the row or a peer it settles is shared; `conflicts.bulk_accept` answers the pair `failed` with the message. |
| `namespace.guide_set`, `namespace.tune_apply` for a guide draft                                                                                                                                                                                                           | 403 `review_required` with "This namespace requires independent review: a person saves the guide."; the draft answers `failed`.        |
| `namespace.rollback`, `namespace.restore` into a namespace that exists, `memory.consolidate` with no `user_id`                                                                                                                                                            | 403 `review_required`; a dry run is refused too.                                                                                       |

A background pass that the rule refuses counts the refusal as `review_required` in its
result and goes on to its next row: the code-link pass that follows a rename.

The rule is read at every write by a writer who is not a person and is never cached, so
a write that begins after the rule was turned on is not served through any replica. When
the rule cannot be read, such a write answers 503 `OVERLOADED` with `retry_after_s: 1`
and stores nothing, whether the rule is on or off; a person's write is stored. A
`conflicts.bulk_accept` pair and a `namespace.tune_apply` guide draft answer `failed` in
place of the 503: the pair with a reason that says to
[send it again](./conflicts-and-refusal.md#resolving-conflicts), the draft with
`code: "OVERLOADED"` and the 503's message in `detail`.

## Racing writers: `if_match_sha256`

`memory.set`, `memory.get` and `memory.get_by_id` return `content_sha256`. Pass it back as
`if_match_sha256` and the write succeeds only if the live row still has that content.

For a missing key, `memory.set` also accepts `if_match_sha256="absent"`. The write
requires no unexpired row under the full identity and key; `agent="*"` is refused.
Two conditional creators cannot both replace the same absence: the loser gets 409
`PRECONDITION_FAILED`, reads the winner, and retries with its hash. A deleted or expired
row can be created again. Expiry does not bypass the row's lock, pin or retention policy.
An omitted or empty precondition keeps unconditional set behavior. The absence value
also reaches `memory.pin` and `profile.set` through their `memory.set` write path;
`memory.update`, `memory.update_by_id` and `memory.move` require a content hash.

```python
from loom import Agent
from loom.errors import PreconditionFailed

async with Agent(org="acme", namespace="support", agent="triage-bot") as agent:
    row = await agent.memory.get("customer/4812/plan")
    try:
        await agent.memory.set(
            "customer/4812/plan",
            "Customer 4812 is on the Enterprise plan since the March renewal.",
            tags=["customer", "billing"],
            if_match_sha256=row["content_sha256"],
        )
    except PreconditionFailed:
        ...  # re-read (the error carries current_sha256), decide, retry
```

The 409 of a row graded `high` carries an empty `current_sha256`, whichever op took the
precondition: read the row by key (`memory.get` or `memory.get_by_id`, an audited read)
and retry with the hash that read returns; an empty `if_match_sha256` checks nothing, so
never resend the empty hash.

`memory.update`, `memory.update_by_id` and `memory.move` (source row) accept the same
precondition. [`memory.verify`](./history-and-provenance.md#attestation-memoryverify)
accepts it for the row being attested or revoked, and takes the hash a `memory.get` or
`memory.get_by_id` read returned. The Python SDK coalesces a burst of `set` calls from
one identity into one `memory.bulk_set` (from the third set inside 200 ms); a coalesced
result carries `coalesced: true` and no `content_sha256`. A set with `if_match_sha256`
is never coalesced. `namespace.register_category` takes the same field for a category:
`absent`, or the SHA-256 of the description read; its refusal carries no hash
([reading a namespace's health](../namespaces-and-sharing.md#reading-a-namespaces-health)).

A `memory.set` or `memory.update` that carries the precondition holds a lock on its key
from the check to the insert, so of two writers holding the same hash only one succeeds.
The lock is a KeeperMap key when the server has a Keeper, and per process otherwise.

## Example

Against the stock stack from the [quickstart](../../getting-started/quickstart.md) (drop
the `Authorization` header in single-user mode):

```bash
curl -sX POST http://localhost:7777/v1/memory.set \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","agent":"ops-bot",
       "memory_key":"deploy/window/prod",
       "value":"Production deploys run Tuesday and Thursday only; never Friday.",
       "tags":["deploy","policy"],
       "entities":["production"]}' \
  | jq '{conflict_verdict, noop, memory_key, content_sha256, next}'
```

With a real embedder, writing `"Production deploys run Monday to Thursday."` to another
key then answers `conflict_verdict: "conflict"`, `peers[0].memory_key:
"deploy/window/prod"` and a `next` naming `memory.update(memory_key='deploy/window/prod',
...)`. Over MCP the same write is the `loom_memory_set` tool.

## Changing and retiring facts

| Op                    | Behaviour                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.update`       | Resolves `memory_key` across the namespace when no identity is given (`"-"` counts as none, and `"*"` for `agent`). One live row: updated. None: `updated=false, reason="not_found"`. Several: 409 `AMBIGUOUS_KEY` with `candidates`. Runs the conflict check and keeps a pin. An expired row answers 409 `EXPIRED` unless `revive=true`.                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `memory.update_by_id` | One row by `(org, memory_id)`. The namespace is resolved and checked before the read; a refusal answers `updated=false`, not 403.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `memory.delete`       | Writes a tombstone, looking past the caller's identity for the key (`found=false` when no live row exists). `memory.delete_version` instead reads only the caller's exact identity (a concrete agent) and, under the key's write lock, deletes only the version it names, else `tombstoned=false, reason="version_changed"`. Consolidated summaries lose the row: retired when no source survives, else `conflicted`. Permanent refusal blocks restoration and later intake of the removed content.                                                                                                                                                                                                                                                                   |
| `memory.move`         | Renames a key, carrying value, type, tags, entities, validity and provenance. The source becomes a redirect (`canonical_key`, `follow=true`) or, with `keep_redirect=false`, a tombstone. The new row is not checked for duplicates or conflicts against the fact it renames. The `depends_on` and `derived_from` edges out of the old key are copied to the new key with their write times and authors, and leave the old key with its last live row; edges into the old key stay and are followed to the new row, so a move without a `value` neither raises nor settles an upstream note (`edges_carried`, `old_edges_kept`); a write that merges into a row the store already held moves no edge. See [optimize a namespace](../../guides/optimize-namespace.md). |
| `memory.lock`         | `read_only` refuses value, expiry and deletion changes; `no_delete` refuses tombstone, redact, clear and consolidation. Both refuse `memory.reject` (423 `LOCKED`); a negative-outcome quarantine leaves a locked row as it is, while its negatives keep counting. A writer may lock or tighten (`until`, `ttl_seconds`); `memory.unlock` is admin. `locked=false, reason="not_found"` is not a lock.                                                                                                                                                                                                                                                                                                                                                                 |
| `memory.apply`        | A `target` (keys, a filter, a search or previewed `rows`; filter and search need `limit` ≤ 1,000), an `action` (`delete`, `expire`, `lock`, `label`, `demote`), a `reason`, `dry_run` on by default; a write takes `rows` alone. Each row goes through the single-row path; refusals come back as `refused` rows. Idempotent. Refuses `agent="*"`, and an unknown key inside `target` or an action block with a 422 ([unknown fields](../../reference/http-api.md#unknown-and-removed-fields)).                                                                                                                                                                                                                                                                       |

Each row of a `memory.apply` answer says whether it is `pinned`, `verified` (its
attestation binds its current content) or `has_files` (it carries file rules), whatever
its status, and `protected` totals the three over the rows listed. In a filter, `pinned`,
`verified` and `has_files` narrow what the other predicates select (`true`: only such
rows; `false`: none of them) and select nothing alone: a filter of only these is refused
with 422 `VALIDATION_FAILED`. A `keys` or `search` target carries the marks and takes no
predicate. [Writer-set expiry](./retention-and-erasure.md#writer-set-expiry) shows a bulk
expire that leaves pinned and verified rows out.

A `memory.apply` write changes the rows a preview showed, at the versions it showed. Every
row of an answer carries `version` and `version_text`, the same number as decimal text (a
version is above 2^53, which a JSON number in JavaScript rounds): the version written for
an `applied` row, and for any other row the version of the head the call read. A call with
`dry_run: false` names `target.rows`, each `{memory_key, version}` with the row's
`version_text` from the preview; with `keys`, a filter or a search it is refused with 422
`VALIDATION_FAILED`. The server keeps nothing between the two calls. The rows are read
under the call's exact org, namespace, agent, user and session (`user_id` or `session_id`
of `*` is refused with `rows`), and the answer lists every row named, in the order sent:

| A row named in `rows`                                          | Answer                                                                 |
| -------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Its key has no live memory under the call's identity           | `refused`, `NOT_FOUND: no live memory of this key under this identity` |
| Its head carries another version than the one named            | `refused`, `PRECONDITION_FAILED: the row changed since the preview`    |
| Its head changes while the call writes it                      | `refused`, `PRECONDITION_FAILED: the row changed during the call`      |
| It is locked against the action                                | `refused`, `locked <mode>: <reason>`                                   |
| It is already as asked (a `label` or `demote` changes nothing) | `noop`                                                                 |
| Otherwise                                                      | `applied`, or `would_apply` on a dry run                               |

A key never written, a deleted one and one held by another agent, user, session or
namespace all answer the same `NOT_FOUND` row, with no id and no version. An edit, a pin,
an attestation, a lock or a label each write a new version, so a row a person changed
after the preview is refused and the write that changed it stays. Under Postgres a `delete`
is decided by its commit, which checks the head: when a write lands after that commit, above
the tombstone, the row answers `applied`; on ClickHouse, when a write lands while the delete
checks the key, the row answers `refused`. In both the write stays. `matched` counts the
named rows that have a live memory; one refused row never stops the next, and nothing is
rolled back.

The call is idempotent. Sent again with the same `Idempotency-Key` and body, it returns
the stored answer and runs nothing; sent again without a key, it finds each row changed,
gone or already as asked and writes nothing. A preview repeated under one key also
returns the stored preview, so a preview takes a new key each time, or none.

### Amend or update

`memory.update` replaces the current text: the correction holds from now on, and the
text it replaced answers only reads of the past. Use it when the fact changed or was
wrong all along.

A save of the text drops a fact's citation. On a fact that
[cites a document](#citing-a-document-on-a-proposal), `memory.update` or
`memory.update_by_id` with a `value`, changed or not, writes the new version without the
stored references and without `source_resource_id`: the person who saves the text stands
behind it without the old source. An edit that names only tags, concepts or relations
keeps the citation.

`memory.amend` corrects a period that is over and leaves the current text alone. "The
on-call owner from 5 to 15 January was B, not A" is an amend: `value` is recorded for
the half-open span `[valid_from, valid_to)`, the head stays the key's newest version,
and a read with no time field answers as before. A read about a date inside the span
answers the corrected text ([past-time reads](./past-time-reads.md#corrections-of-a-past-period)).

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/memory.amend" \
  -H "Authorization: Bearer $LOOM_TOKEN" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","memory_key":"oncall/owner",
       "value":"the on-call owner was B",
       "valid_from":"<YYYY-MM-DD>T00:00:00Z","valid_to":"<YYYY-MM-DD>T00:00:00Z",
       "reason":"roster fix"}'
```

The key is resolved as `memory.update` resolves it. The span must not be empty, end in
the future or end after the current text's own `valid_to` (422 `VALIDATION_FAILED`
naming the rule). The call writes nothing `memory.set` would refuse for the caller and
the key: another member's row answers 403, a locked key 423 `LOCKED`, a refused value
422 `BLACKLISTED`, and a deleted key `amended: false, reason: "not_found"`. An expired
key answers 409 `EXPIRED`; revive it with `memory.update` first. `if_match_sha256`
amends only while the current text carries that hash. The audit row holds the key, the
span, `reason`, both versions written and the hash, never the text. A repeated call
writes a second correction, which changes no answer. `loom history amend` and the
memory drawer's History section send the same call.

## Provenance fields

The server stamps `actor` (`human:<subject>` or `process:<subject>`, from the token) and
`source_class` on every row. A request may only downgrade `source_class` to `external`,
`imported` or `derived`; any other value is a 422. `external` matters: `memory.ask` keeps
unattested external rows out of synthesis. `source_resource_id` records the primary
source (a path, document id or URL). The values are in
[memory concepts](../../concepts/memory.md); reads are in
[history and provenance](./history-and-provenance.md).

## Validity time: `valid_at` and `valid_to`

`created_at` is when Loom recorded the row, `valid_at` when the fact became true, and
`valid_to` when it stopped. A search and the context served to a session drop a row past
its `valid_to`. `memory.get` and `memory.list` still return it. Extraction fills
`valid_at` for past-tense state changes; most writers leave it unset.

`memory.timeline` orders by `coalesce(valid_at, created_at)`, or by `valid_to` for a row
with no `valid_at` that ended before it was written. `memory.get`,
`memory.get_by_id`, `memory.bulk_get`, `memory.list`, `memory.search`, `search.query` and
`memory.ask` answer `as_of` (what held on that date) and `known_as_of` (what was
recorded by then) from the version history, with what the answer covers
([past-time reads](./past-time-reads.md)). On `memory.search` and `memory.ask`,
`as_of_basis: "knowledge_time"` reads `as_of` as a record time.

## Tags, entities and files

- `tags` filter recall (OR semantics) and carry per-tag policy from the namespace's
  `tag_registry`. `namespace.taxonomy` lists the namespace's top tags and entities.
- `entities` are stored lowercased, so `entity_filter`, the entity graph and
  `memory.timeline` find the row at once. Without them the `entity_extractor` worker
  fills them later. A `memory.set` that sends none and repeats the value the row holds
  keeps the row's entities, so the worker reads only changed text; the one case that
  keeps none is in [entities on a revision](../entity-graph.md#entities-on-a-revision).
- `files` names up to 32 repository files the fact is about; `memory.for_file` serves it
  before an edit. Unset, files are detected from the value. The coding plugins' file block
  asks the session's namespace for rows that carry one of the checkout's `repo:<id>` tags
  (the `project:` tag in a checkout with no remote), so a row saved there with `files` and
  without that tag is not in the block. The plugins' own captures carry the tag, and a
  `memory.set` over an MCP connection bound to an indexed repository takes it when the call
  names no `repo:` tag; any other writer passes the tag itself. A row in the repository's
  primary code namespace, which the block reads beside the session's, needs none
  ([what the file block asks for](../integrations/claude-code.md#hook-context-does-not-appear)).

## Expiry on a write

A row expires only when its writer or the namespace owner asks: `ttl_seconds`,
`valid_to`, or a configured retention window. `on_expire` is `tombstone` (default),
`demote` or `anonymize`. `clear_expiry=true` overrides type and namespace defaults. An
edit to other fields keeps a live expiry. See
[retention and erasure](./retention-and-erasure.md#writer-set-expiry).

## Short-lived facts

A fact that is true only until a date should say so on the write. Two fields do
different jobs.

`valid_to` is the date the fact stops. A search and the context a session is given drop
a row past that date. A key read does not. `memory.get` still returns the row, and
`memory.list` includes it. Use `valid_to` when later searches should stop offering the
fact and a direct read should still show it.

`ttl_seconds` with `on_expire` `demote` hides the row once the clock passes, until
`memory.sweep_expired` (admin) applies the demotion. On one write with `ttl_seconds` 2,
`on_expire` `demote` and an `expire_reason`, `memory.get` returned the row with
`confidence` 1.0 and `on_expire` `demote` before the deadline. After the deadline, and
before the sweep, `memory.get` returned `found: false`. The sweep answered `demoted: 1`.
The next `memory.get` returned the same value at `confidence` 0.5
(`LOOM_MEMORY_EXPIRY_DEMOTE_FACTOR`), with `expires_at` cleared and `expire_reason`
prefixed `demoted on expiry:`. `on_expire` `tombstone` and `anonymize` are the other
two endings; the table is in
[writer-set expiry](./retention-and-erasure.md#writer-set-expiry).

```console
$ loom call memory.set org=dev namespace=local agent=coder key=sprint-cache \
    value='The in-process cache is a stop-gap for this sprint.' \
    ttl_seconds=1209600 on_expire=demote expire_reason='stop-gap for this sprint'
```

`memory.touch` changes the expiry of a row that is already stored, without a new value.
`clear_expiry=true` on `memory.set` drops a live expiry.

## Importing from another memory system

`memory.import` writes up to 200 facts another memory system already distilled. Each
entry is the fact's text plus, optionally, `tags`, `valid_at` (when the source first knew
it), `source_trace` (its id or path there), `category` and `sensitivity`. The write is a
`memory.bulk_set` underneath, so each entry meets the same checks: identity dedup, the
lock and pin guards, the blacklist, the sensitivity rule, inline embedding and the
conflict verdict. Every entry gets the conflict check, whatever
`LOOM_BULK_CONFLICT_CHECK_MAX_ENTRIES` caps a `memory.bulk_set` at. In a namespace on
`newest_wins` that verdict can retire a live memory the imported item updates, as any write
there does; such an entry answers `written` (`refines`). The value-update linker of the
extraction path (`LOOM_MEMORY_EXTRACT_VALUE_UPDATES`) never runs for an import.

- **The key comes from the text:** `import:` and the first 24 hex characters of the SHA-256
  of the text as given, so the same text always lands on the same key. The key is a digest
  of the text, so anyone who can see a key can confirm a guessed text against it: do not
  import a secret as an item.
- **Re-runs write nothing new:** an entry whose key holds its text comes back `skipped`
  (`unchanged`) in any session the token may read (an `own_session` token reads only its
  own, see below), and the stored row keeps the tags, `valid_at`, `source_trace` and
  sensitivity it was written with; an entry naming another `sensitivity` answers `skipped`
  (`sensitivity_kept`), and `memory.set` changes the stored level. The import reinforces
  nothing, unlike a restatement through `memory.set` or `memory.bulk_set`, so re-runs never
  raise a memory's reinforcement; a fact already held under another key comes back `held`.
- **An item edited in the source** has new text and so a new key: the import adds it and
  leaves the old fact as it is (the conflict check may flag the pair), so delete or revise
  the old one yourself.
- **The text is embedded and indexed alone:** a key that is only the digest (`import:` and
  24 lowercase hex characters, nothing else) puts no `(#key)` suffix on the excerpt a row is
  embedded and lexically indexed by, and builds no key-axis vector, so an imported fact
  relates to other memories through its text, as a hand-written one does. A later
  `memory.set` or `memory.bulk_set` of the same key follows the same rule, so its vector
  stays comparable with the imported one; a key of any other shape keeps its suffix. Only
  the first 1,200 characters of an item's JSON encoding are embedded and indexed (a non-
  ASCII character takes six of them, one outside the Basic Multilingual Plane twelve), so
  split a longer item into several.
- **A key that was deleted, retired or rejected stays so:** before the write, the import
  reads each key's newest version in every session of the identity that the token may read
  (only its own session for an `own_session` token), tombstones and rows of every status
  included; the newest version across those sessions decides, whichever session holds it. A
  key its owner deleted comes back `skipped` (`deleted`), one a newer fact retired `skipped`
  (`superseded`) and one marked wrong (`memory.reject`) `skipped` (`rejected`); none is
  written again. A key holding a proposal comes back `skipped` (`proposed`): only
  `memory.proposal_decide` moves a fact out of its trial. A live key holding other text was
  corrected (`memory.set`, `memory.update_by_id`, a pin) or anonymized by an expiry
  (`on_expire=anonymize`) and comes back `skipped` (`revised`), before the bulk write's own
  pin and lock guards. A status the import does not recognise leaves the key as it is too,
  as `skipped` (`unknown`). The read and the write are not atomic: a delete that lands
  between them must still pass the committed write's policy checks. Refused content is
  blocked under another key too; ordinary retirement does not record permanent refusal.
- **Import does not reverse a tombstone:** explicit deletion and clearing also refuse
  the removed content. `memory.restore` can reverse an automatic tombstone within
  14 days when no refusal exists. Erasure preserves consent fingerprints,
  so removing stored rows does not grant permission to import their content again.
- **Provenance:** every row is `source_class=imported`, `valid_at` is the source's time
  and `created_at` the import's. An entry with no `source_trace` is traced by its key.
- **Categories:** a `category` the namespace registered (`namespace.register_category`) is
  linked to the key once the key holds the fact, as `memory.assign_category` links one. A
  link already stored is left as it is, so a re-run does not bring back a link the owner
  rescinded, unless the rescind lands while the import runs. When the category is not
  linked, the result's `note` says why: `category_unregistered` (the namespace has no such
  category), `category_refused` (a token bounded to one user or one session links none,
  since a link has neither axis; it is refused `memory.assign_category` too),
  `category_not_linked` (the key does not hold the fact and has no link) or
  `category_rescinded` (a link the owner rescinded, left so). The note never changes the
  entry's outcome. A live link already stored for the key answers no note, and an entry its
  own request superseded (`newest_wins`) is linked like any written one. What an erasure
  leaves of the links: [retention and erasure](./retention-and-erasure.md#erasure).
- **`dry_run=true`** makes every check and writes no memory row, embedding, category link,
  audit row or usage event. It still pays for the embedding of each entry it sends to the
  bulk write, since the conflict check reads the vectors (and those vectors land in the
  embedding cache, `loom.embedding_cache`), and counts a blacklist pattern's hit. A
  `conflicted` or `refines` entry is previewed before a real write settles its peers, so it
  may land without the flag or the retirement if its peers change first.

Each result carries the entry's `index`, its `key`, an `outcome` and, when the entry was
not plainly written, a `reason`:

| `outcome` | `reason`                                                                                                                                                                                                                                                                                                                                                                                          |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `written` | Empty, `duplicate` or `conflicted` (the status the conflict check stored the row with), `refines` (under `newest_wins` the item retired the live memories it updates), or `proposed`: under [the review rule](#the-review-rule) the item is stored as a proposal, whatever its verdict.                                                                                                           |
| `held`    | `merge` (the same fact after canonicalisation) or `identity_duplicate` (the same text under another key, named in `held_by`); nothing is written or reinforced.                                                                                                                                                                                                                                   |
| `skipped` | `unchanged`, `sensitivity_kept`, `deleted`, `superseded`, `rejected`, `proposed`, `revised` (the key holds other text: a correction, or an expiry anonymized it), `repeated` (an earlier entry of the request with the same text was written) or `unknown` (logged: a status the import does not recognise).                                                                                      |
| `refused` | `blacklist`, `pinned` or `locked` (only when the key is pinned or locked between the import's read and its write), `pinned_peer` (too close to a pinned memory), `checks_required` (a required regression suite holds the text) or `review_required` (under [the review rule](#the-review-rule) the key holds an accepted fact, which an import by a writer who is not a person leaves as it is). |

An entry refused as `checks_required` carries `content_sha256`: its key is one a
[required regression suite](../../architecture/regression-suites.md#a-batch-write) covers,
and the suite holds no passing results for the item's text. Once an administrator of the
namespace records them for that hash with `knowledge.suites.submit_results`, a re-run
writes the item. The other entries of the request are written, and a `dry_run` reports
the same entries. The import says `refused`, never `held`, for a suite's refusal: `held`
means another memory holds the fact.

Under `newest_wins`, two entries of one request that state the same attribute differently
keep only the newer: the later `valid_at` (an undated entry counts as said at the time of
the import), then the later in the request. The other still answers `written`, and its row
is stored `superseded`.

An entry with the same text as an earlier one must be identical to it (otherwise the
request is a 422 naming both indexes), and answers as that entry did, except after a
write, when it is `skipped` (`repeated`).

`totals` counts the outcomes, and `dry_run` echoes whether the request was a dry run. A request
with more than 200 entries is refused with 422, and each call draws from its own
[rate-limit class](../../reference/http-api.md#rate-limits), `memory.import`. The op is
listed on no MCP toolset: an MCP client calls `loom_memory_import` by name. Fields:
[operations reference](../../reference/operations/memory.md#memoryimport).

## Proposals

`memory.set(proposed=true)` writes a fact on trial (`status='proposed'`). It is served only
to reads that pass `include_proposed`, and never retires, supersedes or flags an established
fact. A proposal waits for review whatever its type or sensitivity: an `episodic` or
`profile` row and a `high` value are stored `proposed` too, and stay out of the profile
render, the context pack and every search until they are accepted. The `relations` a
proposal names stay out of the fact graph, and accepting it does not add them: state them
again once it is established. A key that already holds a fact answers 409
`KEY_HOLDS_FACT`. `memory.proposals` lists proposals with the graded runs that relied on
each. A run in the proposal's namespace counts toward its trial when it names the key in
`run.complete(memories_used=…)`, is graded with `run.grade`, and started at or after the
proposal's current text was first written. Pass thresholds mark a
proposal ready for review. With `proposal_policy.mode="auto"`, `reject_after_fails` can
reject a proposal; automatic acceptance is refused. See [runs](../runs.md).

The counts follow the text. A proposal's floor is the time its current text was first
written in its present unbroken run of versions, read from the stored content hash of the
key's history: `graded_passes`, `graded_fails` and `last_graded_at` are of the graded runs
that started at or after it, and `graded_set_aside` counts the ones that started before
it, which are neither a pass nor a fail. Proposing the key again with other text moves the
floor to that write, and so does text that returns: a key that held A, then B, then A
counts from the second A. A version that keeps the text (a pin, a tag, a lock) moves
nothing, and a key that never held other text has no floor, so every graded run that named
it counts. A version's write time holds whole seconds, and a run that started in the
floor's second counts. When several pending proposals share a key, the latest floor among
them decides for the key. The policy's rejection reads the same counts: a rewritten
proposal is not rejected for the failed runs of the text it replaced. A grade whose keys
hold more pending proposals than `LOOM_MEMORY_PROPOSALS_SCAN_CAP` judges only the keys
whose pending proposal it read, and leaves the others to a later grade. A history that
cannot be read fails the listing and rejects nothing. A server a release behind counts
every graded run that named the key and answers no `graded_set_aside`; a client tells the
two apart by that field.

A copy rule's run writes proposals too: each memory the rule newly selects is stored in the
rule's namespace as a `proposed` copy whose `actor` is the rule's owner and whose
`source_trace` is `copy_rule:<rule_id>@<revision>`. It is listed and decided like any
other proposal, and the owner cannot accept it. See
[copy rules](../namespaces-and-sharing.md#run-a-rule).

Each listed proposal that a copy rule's run wrote names where it came from: `copied_from`
is the source namespace stored on the row and `copy_rule` is `<rule_id>@<revision>`. Both
are empty for every other proposal. A proposal rewritten at the key of a run's proposal
names neither: text that a writer proposed there again, or revised, is the writer's and
not the rule's. A server a release behind answers neither field.

Each listed proposal names the other keys under which a pending proposal holds the same
text: `same_text_keys` lists up to five of them in key order, and `same_text_total` counts
all of them, also past the five listed. Equal text means an equal stored `content_sha256`:
the listing reads no text for it and groups nothing by meaning, so two wordings of one
fact do not name each other. Only pending proposals are compared, across the whole
namespace, whatever `prefix`, `tags`, `memory_keys` or `limit` the listing was sent with.
Two pending rows under one key are one key. A `high` row is left out: it names no key and
no row names it. A token narrowed below the namespace is named only the keys of rows
inside its read scope, and its total counts only those rows. When the comparison cannot be
read, both fields stay empty, the answer's `degraded` names `same_text_unread`, and the
listing still answers. Accepting both proposals stays possible: `memory.proposal_decide`
reads neither field. `count_only` compares nothing. A server a release behind answers
neither field.

`memory.proposals` reads ClickHouse. Under the Postgres authority a write is published there
after its commit, and the `memory.set` of a key with no live row can answer before that: its
proposal is listed once it is published
([publication](../../architecture/storage-authority.md#publication)).

Each listed proposal names who proposed it: `actor` is the identity the server recorded
for the write, `human:<subject>` or `process:<subject>` from the writer's token, or a
pipeline's own actor (such as `process:session_contrast`) for a proposal the server wrote,
beside `agent`, the label the writing client sent. `memory_keys` (at most 500 keys that
together fit one 64 KiB parameter; a longer list is refused with a 422) lists only the
pending proposals under those keys; `limit` still applies, and `total` and `count_only`
count the matching rows. A key outside the caller's reach answers as a key with no
proposal. A token narrowed below the namespace (`read_scope`) gets in `conflict_with` only
the ids of rows inside its read scope, and its graded counts, `last_graded_at` and `ready`
come from the runs inside that scope alone. A `high` row lists no `content_sha256`: its
hash comes with its value from `memory.get_by_id`.

The listing starts from the newest proposal. `order="oldest"`
(`loom call memory.proposals order=oldest`) starts it from the proposal that waited longest,
so `limit` and the scan cap (`memory_proposals_scan_cap`) keep the oldest rows in place of
the newest. Both orders go by when each proposal was first written, to the second. Within
one second they go by id, in the direction of the order, so the same rows list in the same
order every time and a later write to a row does not move it. `total` and `count_only`
answer the same number in either order. A server a release behind lists the newest first,
with another order within one second, and names `order` in `ignored_args`.

An answer that leaves proposals carries `next_cursor`. Sent back as `cursor`, it reads the
page after the last proposal of that answer, so a queue of any length is read a page at a
time (`loom proposals list --all` does it). A cursor stands at a proposal, not at a count:
a proposal decided or filed between two pages repeats no row and skips none. It is bound
to the request it was issued for: the namespace, `order`, `only`, `prefix`, `tags`,
`memory_keys` and the caller's read scope. Sent with another of these, edited, or issued
by another deployment, it is refused with a 422; `limit` may change from page to page.
With a cursor, `total` counts the proposals from the cursor's position on, up to the scan
cap. Each call reads up to the scan cap from its position, so an answer under `only` can
hold no proposal and still carry a cursor: the ready ones lie further on, and the client
pages on until an answer carries none. `count_only` takes no cursor. A server a release
behind names `cursor` in `ignored_args`, answers its first page again and carries no
`next_cursor`: a client that sent a cursor appends nothing of that answer and stops.

Each listed proposal carries `advice` and `advice_reasons`. `advice` is `ready` with
`accept` emptied by a blocker; `reject` comes only from the policy's fail limit, and no
blocker removes it. `advice_reasons` is never empty: its entries, each a `code` and a
`title`, come in the order of this table, what decides first, then what blocks an
acceptance, then what informs. A client shows the server's `title`, also for a code it
does not know.

| Code                 | Title                         | When                                                           | Effect           |
| -------------------- | ----------------------------- | -------------------------------------------------------------- | ---------------- |
| `policy_ready`       | Meets the evidence thresholds | `ready` is `accept`                                            | advises `accept` |
| `policy_reject`      | At the failed-run limit       | `ready` is `reject`                                            | advises `reject` |
| `contradicts_fact`   | A conflict is recorded        | `flagged_total` is above 0                                     | blocks `accept`  |
| `harm_reported`      | A harm report is recorded     | `harm_count` is above 0                                        | blocks `accept`  |
| `usage_unread`       | Usage counters unread         | the usage counters could not be read                           | blocks `accept`  |
| `sensitive`          | Marked sensitive              | `sensitivity` is `high`                                        | blocks `accept`  |
| `checks_required`    | Required checks not satisfied | `checks.required` is set and `checks.state` is not `satisfied` | blocks `accept`  |
| `policy_unmet`       | Evidence thresholds not met   | graded runs exist and `ready` is empty                         | none             |
| `untested`           | No graded run relied on it    | no graded pass or fail of the current text                     | none             |
| `stale`              | Waiting 14 days, never used   | first proposed 14 days ago or more, and `used_count` is 0      | none             |
| `proposal_changed`   | Earlier runs set aside        | `graded_set_aside` is above 0                                  | none             |
| `source_unavailable` | Source cannot be read         | `source.state` is `unavailable`                                | none             |
| `same_text_pending`  | Same text also proposed       | another key's pending proposal holds the same text             | none             |

Advice is not a decision: it changes nothing `memory.proposal_decide` allows. `only="ready"`
filters on `ready`, so a proposal whose advice a blocker emptied stays in that listing with
its blocker. A `high` row blocks because the listing serves neither its text nor its hash.
When the usage counters cannot be read, `used_count` and `harm_count` show 0, the row
carries `usage_unread`, and it is not called `stale`. `stale` counts from `created_at`, the
date the row under the key was first written: a key proposed again under the same identity,
also after a rejection, keeps that date, and a key deleted and proposed again starts a new
one. The reasons come from the fields the answer serves its caller: a token narrowed below
the namespace reads no `contradicts_fact` for a conflict outside its read scope, and a
row of `conflict_with` retired since, or one a keep replaces, gives none.
`count_only` computes no advice.

Each listed proposal carries `source`: where its writer said the text came from, and
whether the caller can still read that source. It is the writer's statement: Loom stores
the `source_trace` a write carried and does not verify that the text came from it.

| Field          | Value                                                                                                                               |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `source_class` | The class the server stamped on the row, or "" for a row with none                                                                  |
| `kind`         | What the trace names, as [`memory.provenance`](history-and-provenance.md#who-wrote-it-actor-and-source-class) answers `source_kind` |
| `refs`         | At most two ids, in the trace's order; empty unless `state` is `readable`                                                           |
| `state`        | `readable`, `unavailable`, `none`, `not_recorded`, or "" when the state could not be read                                           |

`not_recorded` is a row with no trace. `none` is a kind with nothing Loom can look up
(`extracted`, `observed`, `consolidated`, `app`, `other`), or a trace that names no id.
`readable` means the caller can read every id of `refs`: a conversation with a live
message in the caller's [session reach](../../architecture/security.md#session-reach), a
review candidate, a run, both sessions of a contrast, or a document of the
namespace. `unavailable` means at least one cannot be read. A source that does not
exist and one the caller may not read are that one state, and it serves no id, so the
answer confirms neither. A private review candidate is `unavailable` to everyone but the
namespace's administrators, and a document address that an assigned source's copy holds
is `unavailable` to every caller. A token narrowed below the namespace is served an id
only for a document of the namespace. A `high` row lists `source` like any other: an id is
never content. When a source read fails, the rows of that kind carry the state "" with no
id, the answer's `degraded` names `sources_unread`, and no advice changes.
`source_unavailable` blocks nothing: a proposal whose conversation was deleted, or was
never recorded, keeps its advice. `count_only` reads no source.

Each listed proposal whose key a [regression suite](../regression-suites.md) covers also
carries `checks`: the suite, its current revision, the state of the row's stored content
(`satisfied`, `failed`, `missing` or `outdated`) and the deciding result set's cases by
outcome, as [`knowledge.suites.results`](../regression-suites.md#read-the-results-of-a-proposal)
answers them for that key and hash. `checks.required` says whether the suite requires
them. `checks` is null for a key no suite covers, for a
token narrowed below the namespace, and when the checks could not be read, which the
answer's `degraded` names as `checks_unread`.

Where the covering suite is
[required](../regression-suites.md#require-passing-results), an acceptance needs the
checks `satisfied` for the exact text the proposal stores, at the suite's current
revision. A key that lacks them answers `checks_required` and stays pending; the other
keys of the call are decided. The check is the last of an acceptance's refusals, a
rejection reads no checks, and an acceptance whose checks cannot be read fails with a
5xx and decides nothing. A direct write of new text to the key and a draft approved in
the review queue meet the same condition at their commit
([the checks, in order](#the-checks-in-order)), and a promotion to shared memory meets
it for the key its shared row is served under; a write under a key outside the suite's
selection is not checked.

`memory.proposal_decide` takes a writer. An administrator of the namespace decides any
proposal, and an acceptance also requires an authenticated human whose subject,
including linked aliases, differs from the proposer: service accounts and anonymous
callers cannot approve. In a namespace that is the caller's own
([own](../../architecture/security.md#session-reach)), a writer, a service account
included, also keeps, drops and reopens the session memories it wrote: proposals
extracted from one of its sessions (`source_class` `extracted` with a `session_id`).
Such a keep attests nothing: the kept row has no `verified_by`, so a read that keeps
only verified memories leaves it out. Any other proposal answers that writer
`not_writer`, and in a namespace that is not its own a writer's call is refused whole
with 403. Every keep of a session memory in a namespace that is the decider's own, an
administrator's included, drops the `decision:proposed` tag and adds the user to the
row's `source_role` tags, so the row reads as decided. Every decision supplies
`approved_sha256`, a map from each key to the `content_sha256` of the text the reviewer
read. A missing hash or changed content leaves that key undecided. The approved revision
records the reviewer's identity and content hash. Pending review survives rejection,
metadata changes, tombstones and snapshot restoration; ordinary writes cannot activate it.
A pending row cannot be moved to another key. The **Proposals** tab of the **Review queue**
at `/admin/review_queue?tab=proposals` lists each proposal with who proposed it and, under
its text, the advice on it and the reasons. A
proposal's key opens its review, and `&key=<key>` in the address, the key percent-encoded,
opens the pending proposal under that key. The review shows the key, for a copy the
namespace it came from with the copy rule and revision that proposed it, the source its
writer stated and whether it can still be read, the proposer, the
agent, when the fact was first proposed, its graded runs, which are the runs that started
after this text was written, with the number of earlier runs set aside, and the advice above the complete
text, and holds both decisions: the tab sends the hash of the text it shows with either
decision, and a rejection can carry a reason. The tab does not undo a rejection:
`memory.proposal_decide` with `decision` `reopen` and the hash of the rejected text puts
the proposal back in the queue, waiting again from that moment.
A call decides one pending row of a key, and the tab decides each of several pending
proposals of one key from its own row. While another proposal holds the key, a review whose
hash would name another proposal, or none ([deciding proposals from a
script](#deciding-proposals-from-a-script)), offers no decision and says why. The check
compares the hashes the list served for the key, also for a writer, whose decision the
server makes among their own session memories alone. Accepting a proposal that recorded a
contradiction while on trial stores it `conflicted`, and it waits on the **Conflicts** tab,
unless every row it contradicted has been retired since.
An administrator, and a writer in a namespace that is their own, can also tick rows and
decide them in one call. **Reject…** takes any number of the listed rows: its plan shows
each row's key, proposer and preview, takes one optional reason for all of them, leaves out
a row whose hash another listed proposal of its key lists, and sends the hashes the list
served. **Accept…** takes at most 20: its plan reads each text whole, shows it with format
and bidirectional control characters drawn as code points, says which proposals land in
Conflicts, leaves out a text it could not read or whose hash would name another proposal of
its key, or none, and sends the hash of each read. Each plan shows, beside each key, the
hash its decision sends: the first 12 digits, with the whole hash in a tooltip and behind a
copy control. A row with no hash is left out of the call and says why. A `high` row has no
checkbox and is decided from its own review. A batch takes one row of a key: while one
proposal of a key is selected, the checkbox of another proposal of that key is unavailable.
The result counts the proposals decided and gives one line for each one left pending, worded
from its `code`, or with its `reason` sentence when the dashboard does not know the code or
the server sends none.
Learnings have a review of their own:
[learnings review queue](./procedures-and-learnings.md#learnings-review-queue).

Some candidates of that queue are private: only an administrator of the namespace lists
them, and everyone else gets neither the row nor a count of it. They are the definition
drafts (`source_kind` `knowledge_gap` and `query_history`,
[definition drafts](../../architecture/definition-drafts.md)) and a curator's drafted
answer (`curator_draft`, [drafted answers](../../architecture/curator.md#drafted-answers)).
A drafted answer is not a proposal: `memory.proposals` does not list it and no read
serves it. A person who administers the namespace accepts it with `learnings.review`
and `approved_sha256`, the `content_sha256` `learnings.list` served for it, and it
becomes a fact with that reviewer as its `actor`. With `decision: "rewrite"` and
`value` the same person stores their own text in place of the draft's: the fact is
`asserted` by the reviewer, cites the draft's document, and the draft is closed
without its text being served ([the review](../../architecture/curator.md#the-review)).

### Have your coding agent ask before it saves

A project instruction can tell the agent to propose a fact instead of storing it.
`memory.set` with `proposed` true writes `status` `proposed`. A search that does not
pass `include_proposed` does not return it. `memory.get` by key does, with that status,
so the writer can read the text it proposed.

Put this in the instruction file the coding agent reads:

```text
When you learn a fact that should outlast this task, call memory.set with proposed
set to true, and with an agent name. Do not call memory.set without proposed for a
new fact. A person reviews the proposal before it is served. A one-off instruction
for this task is not a fact: do not store it.
```

A token is required to name `agent`. The stock server with sign-in off fills `agent`
`http` only when the call has no token.

Review is the three calls in
[deciding proposals from a script](#deciding-proposals-from-a-script): `memory.proposals`,
a full read, then `memory.proposal_decide` with `approved_sha256` set to the
`content_sha256` of that read. A decision without the hash does not bind. The caller
is an administrator, or, for the session memories it wrote, a writer in a namespace that
is its own.

The accepter is not the proposer. A token for the same person who proposed the row
answers `code` `not_independent`, `reason` `the reviewer proposed it; another
administrator accepts it`, and leaves `status` `proposed`. On a server with sign-in
off, a call that carries no token is the one user of that server, and that call can
decide the proposal. The result codes are in the table under
[deciding proposals from a script](#deciding-proposals-from-a-script).

A citation on the proposal is a quote from a stored document, checked at write time.
It is not a copy of the chat turn. See
[citing a document on a proposal](#citing-a-document-on-a-proposal).

The coding-agent plugins do not follow this instruction for their own capture. They
send the session to `memory.set_from_messages`, which writes extracted facts directly.
With [capture review](../integrations/claude-code.md#capture-review) on, the plugin
sends `proposed: true` with the session, and in a namespace that is the person's own
the server holds each extracted fact as a proposal until the person keeps it, through
the agent ("review Loom memories") or on the dashboard. The instruction covers the
agent's own `memory.set` calls, which capture review does not hold. To constrain what
extraction keeps, see
[when captures keep task-only instructions](./extraction.md#when-captures-keep-task-only-instructions).

### Citing a document on a proposal

`memory.set(proposed=true, citations=[...])` ties a proposal to the documents it rests
on. A citation is what [`knowledge.citations.check`](../knowledge.md#checking-a-quote)
takes: a reference to one revision of a document (`ref`) and the quoted words (`quote`).
A proposal takes at most 10. The write checks them once, under the writer's token, and
the proposal's row keeps:

- the grade `cited` in its `grounding` column, which the server sets and no request
  declares;
- in its `evidence` column, one reference for each cited document revision: the
  namespace, the address and the revision, the hash of the text the quotes were compared
  with, the content hash of the document row, one `recheck` token for each quote that was
  found, and the number of quotes that were not.

The row keeps no quoted text: a token names a place in the document and a hash, and a
quote that was not found leaves only its count. The references of one row take at most
16 KiB. `memory.proposals` and `memory.proposal_decide` serve counts, never the
references. `namespace.snapshot` returns the `evidence` column as stored to the
namespace's administrators, so a snapshot of a personal proposal that cites another
namespace holds the cited address, revision and hashes.

A citation the writer cannot read, one whose document is absent and one whose words are
not in the cited revision are not refused: each is counted as not found. These are
refused, each with 422 `VALIDATION_FAILED` and a `reason`, and nothing is stored:

| `reason`                  | The write                                                                                                                                            |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `citations_need_proposed` | carries `citations` without `proposed: true`, on `memory.set` or `memory.pin`                                                                        |
| `citations_too_large`     | cites addresses, or would keep references, of more than 16 KiB                                                                                       |
| `citation_not_shared`     | is for the whole namespace (no `user_id`, no `session_id`) and cites a document of another namespace, or one that belongs to one user; names `index` |
| `citation_namespace`      | names a reserved namespace in `ref.namespace`, or `@me` from a caller with no personal namespace; names `index`                                      |

A proposal for the whole namespace is read by every reader of the namespace, so it cites
only documents every one of them can read. With `dry_run` the citations are checked and
refused the same way, and nothing is stored. A later write to the key keeps only the
citations of that write. `memory.bulk_set` refuses an entry that declares the grade
`cited`. A copy is written for the whole namespace it lands in, so a copy of a `cited`
row is written without the grade and without the references, unless the row is itself
for the whole namespace and the copy stays in that namespace.

`memory.proposals` answers a `citation_check` on each proposal that keeps references,
and `memory.proposal_decide` answers one on each proposal it accepts, checked after the
decision is written:

| Field            | Holds                                                                                                                                                          |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `checked`        | whether a check ran for this proposal                                                                                                                          |
| `reason`         | `over_budget` or `unavailable` when it did not                                                                                                                 |
| `verdict_counts` | the citations by `found`, `not_in_cited_revision` and `unchecked`                                                                                              |
| `reason_counts`  | the citations by each reason that occurred                                                                                                                     |
| `note`           | what the verdicts mean, the fixed text of the quote check                                                                                                      |
| `documents`      | one entry for each cited document the caller's check read: `namespace`, `key`, `revision`, `verdict`, `reason` and `missed`, the quotes not found at the write |

The counts are not stored. Each call checks the kept tokens again under the caller's own
token, so two readers of one proposal can be answered differently. A reviewer who cannot
read a cited namespace is answered `unchecked` with `unreadable`, whether the document
is there or not, and `documents` names no document that reviewer cannot read. A quote
that was not found at the write counts as `not_in_cited_revision` on every read: Loom
kept nothing to check it with again. A document replaced since the write reads
`unchecked` with `superseded`.

One call makes one check of at most 50 kept tokens. Proposals are taken in the order of
the answer while their tokens fit; the first that does not fit and every citing proposal
after it answer `checked: false` with `over_budget`. Name such a proposal in
`memory_keys` to read its counts. A check that fails answers `checked: false` with
`unavailable`, the listing's `degraded` names `citations_unread`, and neither the
listing nor a decision fails. A listed proposal whose text the listing did not read, as
when its row is written again while the listing runs, answers the same way with an
empty `value_preview`: list again to read it. A `high` proposal carries no check in the
listing, and a proposal that cites nothing, a rejection and a key left undecided carry
`null`.

The counts inform the reviewer and change nothing else: not `advice`, not the order of
the listing, and no decision. `found` says the words are in the cited text, not that
they support the proposal. An accepted proposal keeps its grade and its references.

### A correction plan beside proposals

A proposal adds a fact under a key that holds none. A change to a fact that is already
served goes through a [correction](../../architecture/corrections.md): a host
investigates the doubtful fact and submits a change plan, each item a `revise` of one
row at the version it read or an `add` under a free key, with the citations and reports
it rests on. Nothing in a plan is served. An admin who did not prepare the plan
[accepts it by its hash](../../architecture/corrections.md#accepting-a-plan), under the
reviewer rule of a proposal, and each item is then published as that reviewer's own
`memory.set`.

The published row keeps the target row's identity and key. Its `actor` is the reviewer,
its `source_class` is `derived`, its `source_trace` is
`correction:<correction_id>:<item>`, its `source_resource_id` is the first cited
document, and its grade is `cited` with the item's references as evidence. A `revise`
keeps the row's tags, entities, confidence, pin and validity. A plan whose target or
cited document changed since it was written is refused as stale and publishes nothing.

### Deciding proposals from a script

A decision is three calls: list the proposals, read each chosen text whole, decide with
the hashes of those reads. Every surface reaches the same three operations.

| Step                       | HTTP                              | CLI                                  | Python                                  | TypeScript                     | MCP                           | Dashboard                                        |
| -------------------------- | --------------------------------- | ------------------------------------ | --------------------------------------- | ------------------------------ | ----------------------------- | ------------------------------------------------ |
| Select the proposals       | `POST /v1/memory.proposals`       | `loom proposals list`                | `agent.client.memory.proposals()`       | `loom.memory.proposals()`      | `loom_memory_proposals`       | The row checkboxes of the **Proposals** tab      |
| Plan: read each text whole | `POST /v1/memory.get_by_id`       | `loom proposals show <key>`          | `agent.memory.get_by_id()`              | `loom.memory.getById()`        | `loom_memory_get_by_id`       | **Accept…** reads and shows each text            |
| Apply the decision         | `POST /v1/memory.proposal_decide` | `loom proposals accept`, `reject`    | `agent.client.memory.proposal_decide()` | `loom.memory.proposalDecide()` | `loom_memory_proposal_decide` | The plan's **Accept** or **Reject** button       |
| Read each key's outcome    | `results[].code`                  | Each key's line, and the exit status | `out["results"]`                        | `out.results`                  | `results` in the tool result  | The result's line for each proposal left pending |

An acceptance sends the hash of the full read (`memory.get_by_id`), because the reviewer
read the whole text. A rejection sends that hash or the one `memory.proposals` listed
beside the preview; a `high` row lists none, so it is rejected with the hash of its full
read. Build `memory_keys` and `approved_sha256` from the keys the reviewer chose, never
from every row the list answered. A call decides one pending row per key: when several
identities hold pending proposals under one key, the hash names the row, and a hash that
two of them share decides neither. Among several pending proposals of one key a row is
named by the hash `memory.proposals` lists, so a value whose listed and full-read hashes
differ, such as an object with a null field, is rejected with the listed hash, answers
`changed` to an acceptance, and is accepted once it is the key's only pending proposal.
A full-read hash that another pending proposal of the key lists names that proposal, or
neither when this one lists it too, so compare it with the key's listed hashes before
sending it.
A call whose keys hold more pending proposals than `memory_proposals_scan_cap` is refused
with a 422 and decides nothing: send fewer keys. The owner's automatic policy names no
text, so it rejects a key only while one pending proposal holds it.

`memory.proposals` with `mine` lists only the session memories waiting for the caller's
review: those extracted from its sessions under its token and, where the namespace is
its own and it administers it as a person, or for the one user of a server without
sign-in, every session memory there. Each proposal of a `mine` page carries
`kept_tags`, the tags a keep writes, so a script that edits a memory instead of keeping
it as it is sends them with its `memory.set`. A cursor of a `mine` listing pages only
for the caller that asked for it.

A `mine` listing also says what the expiry rule drops soon
([expiry and the cap](./extraction.md#expiry-and-the-cap)). Send `offered_before`, the
time the caller was last offered a review: with `count_only` the answer adds
`expiring_3d`, the memories it counts that were last written before then and are dropped
within 3 days, and on a page each of those proposals carries `expiring`. With `count_only`
and `corrected`, the answer adds `corrected_7d`, the session memories it covers that were
deleted in the last 7 days. Every `mine` answer carries `capture_ttl_days`, the
deployment's `memory_capture_proposal_ttl_days`.

A session memory waits for its own writer's review. In a namespace that is not the
caller's own, the listing, its `count_only` total, its `same_text_keys` and the
**Review queue** badge leave out the session memories another writer's token wrote; a
caller to whom the namespace is its own sees every one, as an agent sign-up's claiming
person sees its agent's. Each listed proposal carries `seen_count`: 1, plus each time a
later extraction by the same identity found its exact text again, which is folded into
it ([held for the writer's review](./extraction.md#held-for-the-writers-review)); 0
when the usage counts could not be read.

Each listed proposal also carries `said_by` and `stage`, read as `memory.get` reads them
([stage and speaker](./extraction.md#stage-and-speaker)), and `label`, the one
parenthetical a printed line puts before its text: `(undecided)`, `(undecided, said=assistant)`
or `""`. The answer's `legend` is one line explaining the labels its page carries, `""`
when none carries one.

On every page in a namespace that is the caller's own, `mine` or not, a session memory
names the rows its keep replaces: its writer's live rows at the key it was captured over
and its sibling keys ([held for the writer's review](./extraction.md#held-for-the-writers-review)).
`replaces` holds at most 5, each with its id, hash and the first 400 characters of its text
(neither for a `high` row), its `kept_tags`, and `by_edit` for a pinned, locked or
definition row, which the keep flags and only an edit replaces; `replaces_total` counts
them all. `flagged_total` counts the other peers a keep flags as conflicting beside it.
Every other row's `flagged_total` counts the rows of its `conflict_with` still live or
waiting, which an accept flags, and its `replaces` is empty. A row outside the caller's
read scope is left out of both.

```console
$ loom call memory.proposals memory_keys:='["deploy_window"]'
{
  "proposals": [
    {
      "memory_key": "deploy_window",
      "memory_id": "<memory_id>",
      "content_sha256": "<listed hash>",
      "actor": "process:release-bot",
      "value_preview": "\"Deploys run on Tuesday mornings before ten\""
    }
  ],
  "total": 1
}
$ loom call memory.get_by_id memory_id=<memory_id>
{
  "found": true,
  "memory_key": "deploy_window",
  "value": "Deploys run on Tuesday mornings before ten",
  "content_sha256": "<hash of the read>"
}
$ loom call memory.proposal_decide memory_keys:='["deploy_window"]' decision=accept \
    approved_sha256:='{"deploy_window": "<hash of the read>"}'
{
  "decided": 1,
  "results": [
    {
      "memory_key": "deploy_window",
      "decided": true,
      "status": "active",
      "reason": "",
      "code": "",
      "memory_id": "<memory_id>"
    }
  ]
}
```

The answers are cut to the fields the route reads. `loom call` exits 0 for every answered
call, so a script reads `results[].code` for each key.

`loom proposals` is the same route as one command, for a person at a terminal or a
scheduled job:

```console
$ loom proposals list --namespace platform-team
deploy_window  process:release-bot      3d  2 pass, 0 fail  accept  2 found, 1 unchecked  satisfied  -            <listed hash>
deploy_day     process:release-bot      3d  0 pass, 0 fail  -       -                     -          -            <listed hash>
standup_time   human:alice@example.com  4h  2 pass, 0 fail  -       -                     missing    unavailable  <listed hash>
3 pending
$ loom proposals show deploy_window --namespace platform-team
deploy_window
  proposer        process:release-bot
  proposed        2027-01-12 09:00:00.000 (3d ago)
  source          run <run id> (readable); class extracted
  same text       also proposed under deploy_day
  graded runs     2 pass, 0 fail (runs that started after this text was written)
  advice          accept
    Meets the evidence thresholds
    Same text also proposed
  citations       2 found, 1 unchecked (superseded 1)
    runbooks/deploys.md @4  found
    runbooks/freeze.md @2  unchecked (superseded)
  note            <the quote check's note>
  checks          refunds revision 3: satisfied; 4 passed, 0 failed, 0 unavailable; required
  content_sha256  <hash of the read>

Deploys run on Tuesday mornings before ten
$ loom proposals accept deploy_window --namespace platform-team \
    --sha256 <hash of the read> --apply
accept: 1 of 1 decided
  active: deploy_window
```

`list` prints each pending proposal's key, proposer, age, graded runs, `advice`, the
`verdict_counts` of its `citation_check`, the `state` of its `checks`, a source column and
the listed hash, and takes `--key` (repeatable), `--mine`, `--order`, `--limit`,
`--cursor`, `--all` and `--json`. A listing that leaves proposals ends, after its count, with the line
`More: --cursor <value> lists the next page, --all lists every page.`; `--cursor <value>`
lists that page, with the same `--key` and `--order`. `--all` reads page after page until
the queue ends and prints one listing that ends `<n> pending`; `--limit` is then the size
of a page, 500 without it, and `--all --json` prints each page's answer on one line as it
arrives. When a server a release behind ignores the cursor, the command prints nothing of
that answer, writes `the list is cut after <n> proposals` to standard error and exits 1.
The
advice column is `-` for an empty `advice`, and the checks column is `-` where `checks`
is null. The source column is `unavailable` where `source.state` is, and `-` otherwise.
The
citations column leaves out a verdict at 0, is `-` for a proposal with no
`citation_check` and `not checked` for one the page's check did not read. `show` prints
each pending proposal under the key whole, with the `content_sha256` that
`memory.get_by_id` answered for that read: the command computes no hash. Under the
`proposed` line it prints the proposal's `label` when it carries one
(`label           (undecided, said=assistant)`), and the answer's `legend` once above
the proposals when any of them carries a label. Then it prints the `source`: the
`kind`, the `refs` when there are any, the `state` in brackets (`not checked` for an
empty state) and the `source_class`; a proposal with no trace prints `not recorded` in
place of the kind and the state. Under the source, for a proposal whose
`same_text_total` is above 0, it prints the `same_text_keys`
(`same text       also proposed under <key>, <key>`), then the total in brackets
(`(7 keys)`) when the server counted more keys than it listed. The graded
line says which runs it counts: `(runs that started after this text was written)` for
an answer that carries `graded_set_aside`, followed, when that is above 0, by the line
`set aside       <n> graded runs that started before this text` (`1 graded run` for
one); for an answer without the field it says
`(runs that relied on this key, not on this exact text)`. Above
the hash it prints the `advice` with the `title` of each entry of `advice_reasons`, and the
`checks`: the suite, its revision, the state, the cases by outcome, and `required` where
the suite is required. Under the advice it prints the citations of a proposal that has a
`citation_check`: the verdict counts with each entry of `reason_counts`, one line for
each entry of `documents` and the `note`. A document's line holds its key, revision,
`verdict` and `reason`, then its `missed` when above 0, the quotes not found at the write
(`found, 1 not_in_cited_revision`), and names the document's namespace when that is not
the proposal's (`returns.md @3 in namespace handbook`). `show` lists the proposal by its
key, so the counts are that proposal's own. For a session memory whose keep replaces
rows, in a namespace that is the caller's own, it prints `replaces` under the line
`keeping         <n> rows under its base key` (`replaces_total`): one line per named
row, `replaces` or, for a `by_edit` row, `leaves`, then its id and quoted text, or
`a sensitive memory` for a row whose text is not served, a `by_edit` row followed by
`beside it, flagged: pinned, locked or a definition`, and `and <n> more` for the rows
it does not name. For a proposal whose acceptance flags rows as contradicted it prints
how many (`flagged_total`; for an answer without it, the ids it names). It names the
first five and prints the command that reads one only when the ids it can name are as
many as that count: the ids of `conflict_with` a keep does not replace, with the
`by_edit` rows. `conflict_with` keeps every id recorded on trial, so a row retired
since, or a replaced row `replaces` does not name, leaves the count alone
(`contradicts     1 row`). A row a keep replaces is never printed as a contradiction:

```console
$ loom proposals show deploy_day_r4f1c2a --namespace alice-notes
undecided: put forward, never decided; said=assistant: said by the assistant, adopted by no user turn; lines marked undecided are not rules: ask the user before acting on one.

deploy_day_r4f1c2a
  proposer        human:alice@example.com
  proposed        2027-01-15 07:30:00.000 (4h ago)
  label           (undecided, said=assistant)
  source          conversation <conversation id> (readable); class extracted
  graded runs     0 pass, 0 fail (runs that started after this text was written)
  advice          -
    No graded run relied on it
  keeping         1 row under its base key
    replaces <id> "Deploys run on Tuesdays."
  checks          -
  content_sha256  <hash of the read>

Deploys run on Wednesdays.
```

For a proposal that recorded a contradiction while on trial:

```console
$ loom proposals show standup_time --namespace platform-team
standup_time
  proposer        human:alice@example.com
  proposed        2027-01-15 07:30:00.000 (4h ago)
  source          conversation (unavailable); class extracted
  graded runs     2 pass, 0 fail (runs that started after this text was written)
  advice          -
    Meets the evidence thresholds
    A conflict is recorded
    Required checks not satisfied
    Source cannot be read
  contradicts     7 rows: <id>, <id>, <id>, <id>, <id> and 2 more
    read one with: loom call memory.get_by_id memory_id=<id>
  checks          refunds revision 3: missing; 0 passed, 0 failed, 0 unavailable; required
  content_sha256  <hash of the read>

Standup starts at half past nine
```

The advice, its reasons, the citation counts and the checks are the ones
`memory.proposals` answered: the command derives none of them, and prints `-` for an
advice, a citation check or checks the server did not send, no source line for an
answer with no `source`, and no same-text line for an answer with no `same_text_total`. `accept` and `reject` send the key with the hash given in `--sha256`
and fill none from a read, so a key with no hash is not sent.
Without `--apply` a decision prints the keys and hashes it would send, or with `--json`
the operation's arguments, and sends nothing. `--from <file>` (`-` for standard
input) decides a batch: JSON lines, each an object with `key` and `sha256`, sent in file
order as one call. The server refuses a file with more keys than
`memory.proposal_decide` takes, and decides none of them. The file is read whole first,
and a line that is not such an object, or a key named twice, sends nothing. `reject`
takes `--reason`.

A decision prints one line per key, the status of a decided key or the `code` and
`reason` of one left pending, and `--json` prints `decided` and `results`. The command
exits 0 when every key named was decided, 1 when a key stays undecided, when no pending
proposal holds the key `show` names, when a server ignored the cursor `list` sent or when
the server refuses the call, and 2 when a key has no hash or the batch file cannot be
read.

```python
from loom import Agent

chosen = ["deploy_window", "standup_time"]

async with Agent(org="acme", namespace="platform-team", agent="review") as agent:
    listed = await agent.client.memory.proposals(memory_keys=chosen)
    read = {}
    for proposal in listed["proposals"]:
        if proposal["memory_key"] in chosen:
            row = await agent.memory.get_by_id(memory_id=proposal["memory_id"])
            print(proposal["memory_key"], proposal["actor"], row["value"])  # the reviewer reads it
            read[proposal["memory_key"]] = row["content_sha256"]
    out = await agent.client.memory.proposal_decide(
        memory_keys=list(read), decision="accept", approved_sha256=read
    )
    for result in out["results"]:
        print(result["memory_key"], result["code"] or result["status"])
```

```ts
import { LoomClient } from "@clickhouse/loom";

const loom = new LoomClient({ baseUrl, apiKey });
const chosen = ["deploy_window", "standup_time"];

const listed = await loom.memory.proposals({ org, namespace, memory_keys: chosen });
const read: Record<string, string> = {};
for (const proposal of (listed.proposals ?? []).filter((p) => chosen.includes(p.memory_key))) {
  const row = await loom.memory.getById({ org, memory_id: proposal.memory_id });
  console.log(proposal.memory_key, proposal.actor, row.value); // the reviewer reads it
  if (row.content_sha256) read[proposal.memory_key] = row.content_sha256;
}
const out = await loom.memory.proposalDecide({
  org,
  namespace,
  memory_keys: Object.keys(read),
  decision: "accept",
  approved_sha256: read,
});
for (const result of out.results ?? []) {
  console.log(result.memory_key, result.code || result.status);
}
```

Each result carries `decided`, the row's `status` after the call, the `memory_id` of the
row that was decided or judged (empty when the key named none), and for an undecided key
a `code` with its `reason` sentence. A client shows a code it does not know by its
`reason`.

| `code`             | When                                                                                         | `reason`                                                                                      |
| ------------------ | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `""`               | The key is decided                                                                           | `""`                                                                                          |
| `not_found`        | No live row holds the key                                                                    | `no memory holds this key`                                                                    |
| `not_proposed`     | The key's newest row is not pending                                                          | `not a proposal (status <status>)`                                                            |
| `hash_required`    | The call sent no hash for the key                                                            | `send the content hash of the text you read for this key`                                     |
| `changed`          | The hash names no pending row of the key                                                     | `the text changed since it was read; read it again`                                           |
| `ambiguous`        | Several pending rows of the key match                                                        | `several pending proposals of this key match`                                                 |
| `not_independent`  | The reviewer, or a linked alias, proposed it                                                 | `the reviewer proposed it; another administrator accepts it`                                  |
| `proposer_unknown` | The stored proposer is not a valid actor                                                     | `no proposer is recorded, so it cannot be accepted; reject it and propose it again`           |
| `value_refused`    | An earlier deletion refuses the row's text                                                   | `the value is refused by an earlier deletion; delete the proposal`                            |
| `checks_required`  | A required suite's checks are not satisfied                                                  | `suite <suite> (revision <n>) is required: <what its results say>`                            |
| `not_writer`       | A writer decides a row that is not a session memory it wrote, in a namespace that is its own | `here a writer decides only the session memories it wrote; an administrator decides the rest` |
| `not_rejected`     | A reopen names a key with no rejected row                                                    | `no rejected proposal holds this key`                                                         |

A decision never writes text an earlier deletion refuses: neither an acceptance nor a
rejection. The key of such a proposal answers `value_refused` and stays pending, the
other keys of the call are decided, and the proposal leaves the list once it is deleted
(`memory.delete`). When the deletion ledger changes while the call names those rows, the
call answers 422 with `reason: "forgotten"` and writes no row of the batch.

The same batch sent again answers `not_proposed` for each key it decided and writes
nothing; a decided key that still holds a pending proposal of other text answers
`changed`, because the hash names none of what is left. When a row of the batch changes
between the call's read and its write, the call answers 503 `ADMISSION_CONTENDED` and
writes no row of the batch; the retry answers each key. A decision sent while another
call decides the same row writes nothing for its key and answers as the same decision
sent after that call does: `not_proposed` with the status the row now holds
(`not_rejected` for a reopen), or that 503. One call's decisions are one insert into
the audit log.

### The labelled proposal set

`tests/fixtures/proposal_triage_set.json` holds a set of pending proposals and the `code`
each one's decision answers, so a change to the decide path is checked with no reviewer
and no model. Each case is one key: the writes that put it in the queue, the decision a
script sends for it, and the code of that call, of the same call sent again and of the
call after a correction. The cases are a plan made before the writer proposes other
text, a rejection sent with the hash of another text, two pending proposals of one key
with one text and with two, a text that gains a zero-width space after the plan, an
acceptance by the proposer and one by a service account on a server without sign-in,
where every namespace is the caller's own, a reopen of a proposal that is still
pending, a value an earlier deletion refuses, a `high` row decided from the
list and from its full read, a proposal written with no token on a server that
requires none, an acceptance of a key a required suite covers with no results for
its text, a proposal two graded runs relied on, a proposal filed under one user, of a
key a required suite covers, whose graded runs are under no user, and a proposal filed
under one user that a fact under no user contradicts. Three decisions are corrected with
ordinary writes: the writer deletes an accepted fact and a proposal whose value is
refused (`memory.delete`), and proposes a rejected key again.

`tests/integration/test_proposal_triage_set.py` decides the set over HTTP against a
running server, once as batches, one `memory.proposal_decide` per reviewer and decision,
and once one key per call. It fails when an answer differs from its label, when a decided
key does not hold the status of its decision, or when the batches take as many calls,
and it prints the calls each route made, the keys each decide call decided and the
undecided keys by code. Against a server that requires a token it leaves out the case
written with no token and the service account's acceptance, and prints which cases it
left out. It counts calls and undecided
keys: it does not measure a reviewer's time or whether a decision was right.
`tests/unit/test_proposal_triage_fixture.py` fails when a `code` of the table above has
no case. The set also checks, with a scripted model, four cases of a recommendation that
follows its inputs: an opinion is withheld once the proposal's text or the namespace's
guide changes, an unchanged proposal costs no second model call, and a reader who cannot
read a proposal's stated source is served only that it is unavailable.
[Proposal triage on the labelled set](../../benchmarks/proposal-triage-set.md)
holds the figures of a run.

The same run checks the listings it decides from. Every advice reason of every
`memory.proposals` answer the set reads is backed by a field of the same answer, by the
rules in `tests/fixtures/proposal_triage_rules.py`: `policy_ready` by `ready` and the
graded counts against the `policy` the answer carries, `contradicts_fact` by
`flagged_total`, `usage_unread` by a `degraded` note, and so on for each code. A token
narrowed to one user lists its own proposal with no graded count, no contradiction and
no suite state from outside its scope, and its answer names the contradicting fact
nowhere: not by id, key or value. A change that adds a reason code adds its rule, or the
unit test fails. The case that records a contradiction writes it to ClickHouse, so it
does not run under the Postgres memory authority; the run prints it as not run.

## Facts that need a second look

`curator.status` tells a namespace admin what waits for a person: how many proposals are
pending and how long the oldest has waited, the accepted facts with an open report that
they are incorrect or outdated, a harm report or a failed graded run (`flagged`), the
served facts whose linked code or source document
changed (`stale`), and [what to pin and what to unpin](#what-to-pin-and-what-to-unpin).
The `stale` list includes a fact whose
[cited document](../../architecture/curator.md#a-cited-document) holds another title or
text (`source_changed`) or was deleted (`source_gone`); saving the fact's text takes it
off the list.
It answers with counts, ids and keys, never a value, and changes nothing.

Each `flagged` or `stale` finding names `memory.update_by_id` with the fact's id and, as `if_match_sha256`,
the `content_sha256` that `memory.get` serves for it. Add the new `value` and run it:
the write is refused with 409 `PRECONDITION_FAILED` when the fact changed after the
report. A high-sensitivity fact is listed with no write, because a report cites no hash
of one.

A fact somebody reported with
[`knowledge.reports.submit`](../../architecture/knowledge-reports.md#filing-a-report) as
`incorrect` or `outdated` leads the `flagged` list as `problem_reported` while a report
on it is open, with its open reports as the count and the newest one's id as `ref`. The
fact listed is the accepted row the report names: its agent, user, session and key.
`flagged.reports` holds the namespace's open reports of each kind, when the oldest was
filed, and the reported documents the namespace holds, each with its address, its count
and its newest report's id. A document has no write to run: open its report and correct
the document at its source. `not_listed` counts the reported items the answer does not
list, such as a report on a deleted fact or on a mirrored copy. Reports that could not be
read answer `unavailable: "unreadable"` with every count 0, which is not a count of none,
and the command prints `reports: not computed (unreadable)`. Resolving or dismissing a
report takes its fact or document off the list
([the `flagged` section](../../architecture/curator.md#flagged)).

```console
$ loom curator status --namespace support
proposals: 3 pending, oldest 12 days; 5 filed and 2 decided in the last 7 days
flagged: 2
  Reported incorrect or outdated (2): returns-policy (report 7f3c2a9e5b1d4c60)  fix with memory.update_by_id
  Reported harmful (4): refund-window  fix with memory.update_by_id
  Reported document (1): handbook/returns.md (report 2b8e6d1f0a4c7359)
reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days
stale: 0
primer: guide 120 of 200 tokens; 3 pinned, 620 of 500 tokens; over budget
pin: 1
  Served on 3 or more of the last 7 days, or to 3 or more readers in them; a pin stamps the fact with the person who pins it (served on 5 of 7 days to 4 readers in 9 sessions): deploy-checklist  fix with memory.pin
unpin: 1
  Pinned, with no use labelled in 30 days: spring-sale-banner  fix with memory.unpin
stewardship: nothing waits
reminders: off
`loom curator status --namespace support --json` prints each write's arguments.
```

### What to pin and what to unpin

A pinned fact is in every session's startup context, inside a budget of 500 tokens that
all pins share. The same report lists the candidates:

- `primer` gives the tokens the namespace's guide and its pinned facts spend against
  their startup budgets, and says when either is over.
- `pin` lists the served facts that are not pinned and were served on at least 3 of the
  last 7 days, or to at least 3 readers in them, each with its days, readers and
  sessions as counts ([the `pin` section](../../architecture/curator.md#pin)). Its
  finding names `memory.pin` with the fact's key, the identity that
  holds it and `if_match_sha256`. `memory.pin` writes a whole new version, so read the
  fact and send its `value` and the fields it should keep back with those arguments. The
  new version records you as its writer.
- `unpin` lists the pinned facts with no `used` label in 30 days, and, while the pins
  are over their budget, the least used of the others first. Its finding names
  `memory.unpin` with every argument it needs; the operation needs the admin role. In a
  namespace where no fact has a `used` label the list answers
  `unavailable: "no_usage_labels"` and names no pin: nothing there says which pins are
  used.

### A model's opinion on a proposal

A namespace whose curator mode is `assist` also gets a model's opinion on each pending
proposal: whether the fact fits the namespace's guide (`fits`, `does_not_fit` or
`unclear`) and why (`in_scope`, `outside_scope`, `not_durable`, `sensitive` or
`unclear`). The scheduled pass asks once for each content of a proposal and each
revision of the guide, and `curator.status` serves the answers in its `opinions`
section, with how many pending proposals have one in `proposals.with_opinion`.

A verdict is served only for the text the proposal holds now, under the guide's current
revision. An opinion on a proposal edited since, or given under an earlier revision of
the guide, is withheld: `curator.status` lists the proposal under `opinions.withheld`
with the reason, `proposal_changed` or `evidence_changed`, and no verdict, and counts
it in `proposals.opinion_withheld`. The next pass asks about it again.

A namespace admin asks for opinions on chosen proposals without waiting for the next
pass, at most 20 a request. `loom curator opinions` names the proposals by key, and in
the dashboard the **Proposals** tab's **Get opinions…** takes the selected rows and a
review's **Get an opinion** the proposal under review. Each shows the plan first: the
proposals the model would be asked about, the ones passed over with why, and the
estimated cost. Nothing is sent to a model before `--apply` or **Ask the model**, and a
sent request cannot be withdrawn.

```console
$ loom curator opinions --namespace support deploy-window refund-window payroll-note
would ask the model about 2 proposals:
  deploy-window  019a0000-0000-7000-8000-000000000001
  refund-window  019a0000-0000-7000-8000-000000000002
passed over 1:
  payroll-note: Marked or read as sensitive
estimated cost: $0.0028 for 2 calls
starts at the curator's next check, within 5 minutes; a sent request cannot be withdrawn
dry run: nothing was sent; re-run with --apply to send it
```

The curator's worker serves the request at its next check. `loom curator status` prints
the namespace's newest request on one line, and the **Proposals** tab shows its state
until it ends ([a request for opinions](../../architecture/curator.md#a-request-for-opinions)):

| State          | What it means                                                                                                                           |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `queued`       | The request is filed and no worker took it yet.                                                                                         |
| `running`      | A worker took it and asks the model about each proposal.                                                                                |
| `done`         | The worker closed it. Fewer opinions than proposals means the model work stopped early; it says why.                                    |
| `expired`      | No worker took it within 20 minutes, and none will. Ask again.                                                                          |
| `abandoned`    | Its worker stopped or its model work failed before it finished, and it stored no opinion. Ask again.                                    |
| `mode_changed` | The namespace left `assist` mode before a worker took the request or between two of its calls. Opinions are asked for in `assist` mode. |

A request that expires or is abandoned twice points at the curator's worker, which an
administrator of the deployment checks. A namespace holds one open request at a time.

In this mode the curator sends content of this namespace to the deployment's model
provider: the namespace's guide, the text of each pending proposal of its shared scope
that is not marked `high`, cut to 2,000 characters, the questions people keep asking
that no search answered, the text of open missing-knowledge reports, cut to 600
characters, the passages of its shared documents that answer them, and each reported
fact of its shared scope that is not marked `high`, with the words of the report about
it and the passages of its shared documents on the subject. A namespace with
no guide gets no opinion.

An opinion is for the person who reviews the proposal. It accepts and rejects nothing,
and the `advice` of `memory.proposals` does not read it.

```console
$ loom curator status --namespace support
curator: ok, mode assist; the next pass is due 2027-01-16T07:59:00.000Z
last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; counted proposals 3
model: ok; the model answered; 3 calls, $0.0006
proposals: 3 pending, oldest 3 days; 3 filed and 0 decided in the last 7 days
opinions: 2
  Fits the guide (The guide covers it): refund-window
  Does not fit the guide (True for a moment, a task or one person only): lunch-order
needs a new opinion: 1
  Text changed since opinion: standup-time
```

The calls are the namespace's spend, under the operation `worker.curator`, and stop at
`LOOM_CURATOR_CAP_SHARE` of its daily cost cap
([the model step](../../architecture/curator.md#the-model-step)). When no opinion was
given, the `setup` list of `curator.status` says which prerequisite is not met and who
can change it ([what the curator needs](../../architecture/curator.md#what-the-curator-needs)),
and its `budget` section says what the curator spent of its share. In the dashboard an
admin reads an opinion on the proposal's row of the **Review queue**'s **Proposals** tab
and in its review.

### A drafted answer to a repeated question

A pass in `assist` mode also drafts an answer to a question several people asked and no
search answered, when a shared document of the namespace answers it. The model is sent
the question and passages of that document, and its answer is kept only when every quote
it rests on stands in the document. A draft is not a fact: no search and no listing of
memories serves it. It waits in the
[learnings review queue](procedures-and-learnings.md#learnings-review-queue) as a
candidate of `source_kind` `curator_draft`, which only the namespace's administrators
read, until a person accepts it by its hash or rejects it
([drafted answers](../../architecture/curator.md#drafted-answers)).

The pass drafts an answer to an open
[missing-knowledge report](../../architecture/knowledge-reports.md) the same way, from a
shared document of the namespace the report was filed in, and one person's report is
enough: it needs no repeated question, no recorded miss and no kept query text. The draft
names the report and holds none of its words, and its review shows the report beside the
answer. A pass reads at most 10 open reports, another 10 the next day when the namespace
holds more ([a report as a question](../../architecture/curator.md#a-report-as-a-question)).
File a missing-knowledge report in the namespace that should hold the knowledge.

A pass makes at most 5 drafting calls, and none while 20 drafts wait for review in the
namespace. `curator.status` says how each question ended in the `questions` of its
`last_pass`, and whether drafts wait in the `under_draft_cap` entry of `setup`
([the draft step](../../architecture/curator.md#the-draft-step)).

The `drafts` section of `curator.status` lists the drafts that wait, each with the
question it answers, the document and revision it cites, who wrote that document, and
the quote check's verdict with the passage around the quotes
([the section](../../architecture/curator.md#drafts)). The check runs on the call, under
the caller's token, so it states the document as it is now: a draft whose document
changed reads `unchecked` with the reason `superseded`, and one whose document is gone
or whose quote left it has no passage. The section does not hold the drafted answer,
which `learnings.list` serves with its hash. In the dashboard an admin reads all of it in
the draft's review on the **Review queue**'s
[Learnings tab](../../architecture/curator.md#the-review-in-the-dashboard).

The check proves that each quote stands in the document, not that the answer follows
from the quotes. Read a draft against the document it cites before you accept it.

[Curator status](../../architecture/curator.md) describes what each section reads, its
bounds and its codes. In the dashboard the same findings are on the **Review queue**'s
[Curator tab](../../architecture/curator.md#the-dashboard-tab), where each finding opens
its fact.

## Typed records

Records are rows with exact fields, for data that has identity (a ticket, a customer).
They answer predicate questions without parsing text.

| Operation                 | Role   | Does                                                                                  |
| ------------------------- | ------ | ------------------------------------------------------------------------------------- |
| `memory_schema.register`  | admin  | Register a schema: up to 64 `fields`.                                                 |
| `memory_schema.propose`   | writer | Suggest a schema (`status='proposed'`) for an admin to accept.                        |
| `memory_schema.approve`   | admin  | `decision` `approve` or `reject`.                                                     |
| `memory_schema.list`      | viewer | Schemas of the namespace.                                                             |
| `memory.record.write`     | writer | Write one record; constraint violations are rejected.                                 |
| `memory.record.query`     | viewer | Filter by field values and typed predicates, optionally `as_of`; rows carry `status`. |
| `memory.record.history`   | viewer | Every version of one record with its `status`, newest first.                          |
| `memory.record.conflicts` | viewer | Field values that changed when a record superseded another.                           |
| `memory.aggregate`        | viewer | `count`, `sum`, `avg`, `min`, `max` over records, with `group_by`.                    |

- A field has a `type` (`string`, `number`, `integer`, `boolean`) and may be `required`,
  an `identity` field, an enum (`enum_values`), or constrained (`pattern`, `min_length`,
  `max_length`, `min_value`, `max_value`).
- Identity fields derive the key when none is given (`key_source="identity"`), so two
  writes of one entity land on one record. A name-like field (`name`, `title`, `label`,
  `*_name`, `*_title`, `*_label`) keys on its words without case, a leading article or a
  possessive; it drops accents and the other combining marks (the Japanese voicing mark,
  the virama, Thai tone marks; Indic vowel signs stay), so `かぎ` and `かき` share a name key.
  It is refused only when nothing is left once separators (spaces, `_`, `-`), combining
  marks, a leading article and a possessive are dropped. Any other field keys on its
  letters and digits a-z, 0-9 after case folding and compatibility decomposition with
  accents stripped, so `INV-2024/001` and `inv 2024 001` agree. A value with none of those
  (Cyrillic, CJK or Arabic text) keys on every letter, digit and combining mark it holds,
  after NFKC normalisation and case folding. No mark is stripped there: Indic vowel signs,
  Thai tone marks, the Japanese voicing mark and Arabic and Hebrew points tell words
  apart, so `かぎ` and `かき` get two keys, as do a word written with and without its Arabic
  vowel points. A value with any a-z or 0-9 after compatibility decomposition (`30 дней`,
  `2024年度`, `№`, `℃`) keys on those characters alone, so two values that differ only in
  their other characters share one key. Any other field with no letter or digit
  (punctuation, symbols or marks alone) is refused with 400 `MISSING_IDENTITY_FIELD`.
- Each field value carries a `state` (`value`, `unknown`, `rejected`, `absent`).
- `memory.set_from_messages` with `record_schema` and `memory_key` extracts one record.

## Change webhooks

A product built on Loom (a chat service that shows a user what the assistant remembers,
say) can be told when memory in a namespace changes instead of polling for it. A
namespace admin registers a URL with `webhook.register` (or in the dashboard's Settings →
Memory → Webhooks); Loom then POSTs one signed event per change. The event carries ids,
the memory key and the identity tuple, never a value, tags or evidence: the receiver
reads the memory back with its own token
(`memory.get_by_id`), so what it may read is decided when it reads, as for any other read.
A key reaches every registered receiver, including one whose token may not read the row,
so a secret or a fact never goes in a key. Copies into the namespace (`memory.copy_to`,
`memory.cross_promote`) and `namespace.restore` from a snapshot send no event: after one,
the receiver reads the namespace again. The full list of writes that send none is below
the table.

| Event               | Sent after                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.written`    | `memory.set` or `memory.bulk_set` writes a key that held no live row, or a proposal is accepted                                                                                                                                                                                                                                                                                                                                                                                  |
| `memory.revised`    | a new value of a live key (for `memory.set`, also a new type, tags, expiry, confidence, `valid_at`, `valid_to`, sensitivity, files or source): `memory.set`, `memory.bulk_set`, `memory.update`, `memory.update_by_id`, `namespace.rollback`, the source of `memory.move` with `keep_redirect`, an expiry that demotes or anonymizes, a completed run's retention (`demote` or `expire`), the sensitivity sweep's new label, the peers a `conflicts.resolve` `revise` supersedes |
| `memory.tombstoned` | `memory.delete`, `memory.delete_version`, `memory.clear` (one per row it clears), the row a `conflicts.resolve` `contract` tombstones, `memory.dedup_resolve` for the side it tombstones, `blacklist.add` and `blacklist.sweep` for each live row the sweep tombstones, `namespace.rollback` back to a tombstone or removing a key born later, the source of `memory.move` without `keep_redirect`, an expiry that tombstones                                                    |
| `memory.restored`   | `memory.restore`, or `namespace.rollback` reviving a key that is tombstoned now                                                                                                                                                                                                                                                                                                                                                                                                  |
| `memory.redacted`   | `memory.redact` scrubs a historical version, and once for each profile key with versions built from that memory, naming its newest scrubbed version                                                                                                                                                                                                                                                                                                                              |
| `memory.erased`     | an erasure saga completes (`erasure.request`, `collection.delete`, `code.repo.remove`, `code.repo.remove_all`)                                                                                                                                                                                                                                                                                                                                                                   |

Ops that write through `memory.set` (procedures, profiles, learnings, decisions) send its
events. A `memory.set` of the same value with the same type, tags, expiry, confidence,
`valid_at`, `valid_to`, sensitivity, `files`, `source_resource_id` and `source_class` (a
restatement, which only reinforces the row)
sends none; the same value with any of those changed is `memory.revised`. A retry with the
same fields is a restatement and sends nothing; a retry that recomputes a relative expiry
(`ttl_seconds`, a type's retention, the sensitive-data retention) moves `expires_at` and
is `memory.revised`. `memory.bulk_set` skips any entry whose value equals the live row's:
it writes no version and sends no event, even when the entry's tags, expiry or confidence
differ. In one `memory.bulk_set`, a key that an earlier entry of the batch wrote is
`memory.revised`; if the batch's lookup of live keys fails, its revisions are announced as
`memory.written`. A merge (`merged_into_key`) writes no version at your key and sends no
event; neither does a dry run or a refused write.

These writes send no event:

- the summaries `memory.delete` retires with the row they were built from
- `memory.consolidate` and the consolidation worker
- observations and their distillation
- period digests
- `memory.touch`, `memory.pin` and `memory.unpin`, `memory.lock` and `memory.unlock`,
  `memory.verify` and `memory.apply`
- `memory.reject`, and the quarantine `memory.outcome` makes after repeated negative
  outcomes. Both write the row again with status `rejected`, which takes it out of search:
  a receiver that mirrors what Loom serves reads the key again after one.
- `memory.resolve_orphan_duplicates`, which re-activates rows
- `memory.dedup_collapse`, which changes only the search mirror
- `memory.promote` and `memory.demote`, which change the namespace's shared copy, not the
  memory row
- the counters of `memory.outcome` and `memory.outcome_run`
- `memory.assign_category`, `memory.link` and `memory.reindex`
- a proposal (`memory.set` with `proposed`, which is not served until it is accepted) and
  its rejection
- the status change `conflicts.resolve` and `memory.dedup_resolve` make on the rows they keep
- the supersessions a write makes of other rows: the older same-key rows the `newest_wins`
  conflict policy retires, and the peers a `refines` verdict supersedes. The new row's own
  event is sent.
- what the conflict resolver lands later: the rows it retires (`superseded`, under another
  key too), and the `conflicted` flags it sets or clears. The write's own event was sent
  before.
- the `conflicted` and `duplicate` status the write's own check lands. The write's own event
  is sent.
- the undo of an automatic supersession through `memory.restore`
- copies into another namespace (`memory.copy_to`, `memory.cross_promote`)
- `namespace.restore` from a snapshot
- entity backfills
- typed records (`memory.record.*`) and saved chat messages (`conversation.*`). Neither is
  a memory row.

A receiver that mirrors what Loom serves reads `memory.auto_retirements` for the rows the
supersessions above retired: a write's own and the conflict resolver's.

Accepting a proposal with `memory.proposal_decide` sends `memory.written`.

```json
{
  "type": "memory.revised",
  "event_id": "5f0c…",
  "org": "acme",
  "namespace": "chat",
  "agent": "assistant",
  "user_id": "u-42",
  "session_id": "-",
  "memory_key": "user/pref/tea",
  "memory_id": "0b7e…",
  "version": 1790000000000000000,
  "actor": "human:alice",
  "request_id": "r-91c2…",
  "erasure_id": "",
  "occurred_at": "2026-09-20T12:00:00.000Z"
}
```

`memory.erased` carries the `erasure_id` the request returned and no key, user,
identity or requester (`actor` is `-`, `request_id` empty): a namespace erasure goes to that namespace's webhooks, a user's erasure to
every webhook of the org that takes the event, including namespaces that never held
the user. `erasure.status` of a user's erasure answers only a flat org admin or
platform admin whose token names the org, so a receiver's token cannot read the user
id from it.

| Operation            | Role  | What it does                                                                                                                                                                                                                                                                             |
| -------------------- | ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `webhook.register`   | admin | Registers `url`, `secret_ref` and `events` (default all six); the same URL again replaces it. At most `LOOM_MEMORY_WEBHOOK_MAX_PER_NAMESPACE` per namespace (10 by default): two registrations of one new URL at the same moment can make two webhooks, one past the cap; remove either. |
| `webhook.list`       | admin | The namespace's webhooks, with `secret_present` (whether the replica that answered holds a usable secret).                                                                                                                                                                               |
| `webhook.remove`     | admin | Removes one by `webhook_id`; none of its events is sent after the call, save a POST already in flight.                                                                                                                                                                                   |
| `webhook.deliveries` | admin | The last 3 days of events by state: `pending`, `delivered`, `dead`, with the last HTTP status or error.                                                                                                                                                                                  |

**Signing.** Each request carries the Standard Webhooks headers the task inbox webhook
uses: `webhook-id` (the event id; drop a repeat), `webhook-timestamp` (unix seconds;
refuse one more than a few minutes old to bound replay) and
`webhook-signature: v1,<base64 HMAC-SHA256>` over `"{id}.{timestamp}.{body}"`. The secret
lives only in the server's environment: `secret_ref` names the variable, one of the
org's own, `LOOM_WEBHOOK_SECRET_<ORG>__<NAME>`, encoded as for
[task inbox webhooks](../tasks-and-decisions.md); a `whsec_` prefix marks a base64 key,
whose line breaks and other whitespace are dropped.
A secret belongs to the org, not to one webhook: every webhook that names the same
`secret_ref` signs with it, so a receiver checks the signed body's `org` and `namespace`
before acting on an event.

**URLs.** `https` only, unless `LOOM_MEMORY_WEBHOOK_ALLOW_HTTP` is set (a local receiver
in development), and with no user name or password in it. The host must resolve to
public addresses: loopback, private, link-local (cloud metadata) and multicast targets
are refused at registration and at every delivery, unless
`LOOM_MEMORY_WEBHOOK_PRIVATE_HOSTS` names the host. Each delivery connects to the address
it checked and follows no redirect.

**Delivery.** The write leaves one row per event and webhook in
`loom.memory_webhook_outbox` and makes no network call; the `memory_webhook_deliver`
worker sends it. Any 2xx within 10 s (`LOOM_MEMORY_WEBHOOK_ACK_TIMEOUT_SECONDS`)
acknowledges it; the 10 s cover the name lookup, the connection and the status line, and
the answer's body is never read. Anything else is retried after 5 s, 30 s, 2 min, 10 min
and 30 min (`LOOM_MEMORY_WEBHOOK_BACKOFF_STEPS_SECONDS`) and then hourly
(`LOOM_MEMORY_WEBHOOK_MAX_BACKOFF_SECONDS`, which also caps the earlier waits), until
`LOOM_MEMORY_WEBHOOK_MAX_ATTEMPTS` attempts (60 by default, about 2.3 days of retries)
mark it `dead`, and any event a receiver has not taken 2.75 days after it happened is
marked `dead` with "not delivered in time". `actor` is the principal that
made the change, or `worker:<name>` for a change a background pass made (the expiry
sweep, the `delete_version` check).

- **Fairness.** A pass takes events in turns: every webhook's oldest due event, then
  every webhook's second, at most 10 of one webhook
  (`LOOM_MEMORY_WEBHOOK_POSTS_PER_WEBHOOK`), sent one after another, so a receiver that
  answers in 1 s takes about 10 events per pass with the defaults. A pass sends at most
  40 in all (`LOOM_MEMORY_WEBHOOK_MAX_POSTS_PER_PASS`), 4 at a time
  (`LOOM_MEMORY_WEBHOOK_DELIVER_CONCURRENCY`) and one at a time per webhook, so a slow
  receiver holds at most one of the 4. While fewer than 40 webhooks have work, every
  webhook with work gets its first POST of a pass before any webhook gets a second. A
  webhook whose last 5 POSTs failed (`LOOM_MEMORY_WEBHOOK_FAILURES_BEFORE_COOLDOWN`) is
  passed over for a cooldown that starts at a minute
  (`LOOM_MEMORY_WEBHOOK_COOLDOWN_SECONDS`) and doubles up to an hour
  (`LOOM_MEMORY_WEBHOOK_MAX_COOLDOWN_SECONDS`), checked before each POST; a 2xx ends it.
  The cooldown is kept per server process, so a restart or a new worker leader starts it
  afresh. A pass POSTs until every POST could have waited its whole ack deadline, for
  the larger of an even share of the pass (40 / 4 = 10 POSTs per slot) and one webhook's
  whole turn (10 POSTs one after another): max(40 / 4, 10) × 10 s = 100 s after the pass
  starts, and at the latest until
  `LOOM_MEMORY_WEBHOOK_DELIVER_RESERVE_SECONDS` (20 s) before its deadline
  (`LOOM_MEMORY_WEBHOOK_DELIVER_MAX_PASS_SECONDS`, 120 s); the reserve covers the one
  insert after the POSTs. At that point the pass cancels its POSTs still in flight: a
  receiver may already have handled one, but no outcome is recorded, so its event keeps
  the lease and is sent again under the same `webhook-id` once the lease ends. The reads before the POSTs come out of the POST budget, which
  counts from the start of the pass, so when the due-event read grows with the outbox
  backlog, raise `LOOM_MEMORY_WEBHOOK_DELIVER_MAX_PASS_SECONDS`. What a pass did not send
  goes next pass. With fast receivers the ceiling is about 40 events per pass, a pass
  every 5 s while there is work: some 8 events a second per deployment with the
  defaults. A deployment that needs more raises the per-pass and concurrency settings,
  and the pass deadline with them.
- **Waiting and dead events.** While the variable `secret_ref` names is unset or not
  usable (a `whsec_` value that is empty or not base64), the webhook's events wait, and the wait
  counts as no attempt; after 2.5 days they are marked `dead` with "no usable secret".
  An event of a working webhook that a receiver has not taken after 2.75 days (a
  receiver that is down, or a backlog that never reached its turn) is marked `dead` with
  "not delivered in time".
  A pass checks before each POST that the webhook was not removed since it began, so
  after `webhook.remove` only a POST already in flight goes out.
  The events of a removed webhook are marked `dead` by the next delivery pass that runs
  within about 30 minutes of the removal (`LOOM_MEMORY_WEBHOOK_REMOVAL_WINDOW_LEASES` widens
  it); after that they stay listed as `pending` until they expire. Registering the same
  URL again creates a new webhook that does not inherit them. An event whose memory was
  erased before it went out is marked `dead` and not sent: the key's history is read just
  before each POST, so only an erasure that lands during that POST can let one out.
- **Repeats.** An event is sent until a receiver takes it or it is marked dead (see
  above), and a delivered event can arrive more than once, in no order; a change can also
  go unannounced (a failed outbox insert, a registration not yet seen by the serving
  process, a rolling upgrade), so a receiver that mirrors memory re-reads the namespace
  from time to time. Order events by `version`, and read the row back rather than
  trusting the event's age. Two events can carry the same `version`: a `memory.clear` tombstone does not write a new version, so its
  `memory.tombstoned` event carries the version it tombstoned; on a tie,
  `memory.tombstoned` comes after `memory.written` or `memory.revised`. A
  `memory.redacted` event's `version` names the historical version it scrubbed, not a
  new head, so it does not move the key's order; for a profile key scrubbed with the
  memory it built from, that version can be the head, so read the key back. A repeat shares its
  `webhook-id`: a retry, two overlapping passes, and the same version of a memory
  announced twice to the same webhook (a `delete_version` check that runs again) all
  carry one id, so drop an id you have seen.
- **Keeping.** An outbox insert that fails is logged and that event is not sent; the
  write still stands. A webhook registered on one server process applies to writes on the
  others within `LOOM_MEMORY_WEBHOOK_REFRESH_SECONDS`. Events and their delivery record
  are read for 3 days and leave the disk within about 4: each day's events are dropped
  together once the day's last one is 3 days old. An erasure deletes the events in its scope; their delivery records
  name no key or identity and expire with the rest.

## Settings

| Setting                              | Default | Effect                                                                                                                        |
| ------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_MEMORY_VALUE_ADVISORY_CHARS`   | 30000   | Size past which a value earns the oversized advisory. 0 disables.                                                             |
| `LOOM_MEMORY_SENSITIVITY_AUTODETECT` | true    | Detect credential, card, SSN and PIN shapes (`high`) and email, phone and IBAN shapes (`medium`) when `sensitivity` is unset. |
| `LOOM_MAX_REQUEST_BYTES`             | 32 MiB  | Request-body cap.                                                                                                             |

Change webhook settings (`LOOM_MEMORY_WEBHOOK_*`, including
`LOOM_MEMORY_WEBHOOK_DELIVER_ENABLED`, which stops delivery) are in
[configuration: MemoryWebhook](../../reference/configuration.md#memorywebhook).
Conflict and duplicate settings are in
[conflicts and refusal](./conflicts-and-refusal.md#settings). Per namespace,
`namespace.register` sets `conflict_threshold`, `default_conflict_policy` and
`proposal_policy`. See the [configuration reference](../../reference/configuration.md).

## Limits

- **Writes are eventually consistent and not transactional across tables.** A bulk write
  is not atomic.
- **A merge writes nothing at your key.** Read `merged_into_key`.
- **A `memory.set` that names no `sensitivity` drops the stored label.** Re-writing a
  `high` row without it stores the new version with only the detected level, embedded
  unless that is `high`, so restate `sensitivity` on a re-write. A `memory.bulk_set`
  entry that names none and repeats the stored value keeps its label.
- **Fake providers give string-similarity verdicts.** Judge verdicts only with real
  providers.
- **A misspelled argument is refused** (422 `UNKNOWN_ARGUMENT`); an unknown one with no
  close match is served and named in `ignored_args`.
- Error codes are in the [errors reference](../../reference/errors.md).

## Related

- [Search and ask](./search-and-ask.md)
- [Conflicts and refusal](./conflicts-and-refusal.md)
- [Extraction](./extraction.md)
- [History and provenance](./history-and-provenance.md)
- [Investigation agent memory](../../guides/investigation-agent-memory.md): a worked key
  and value shape.
