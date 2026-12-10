# Moving orgs into another deployment

`loom instance export` writes one deployment's orgs into a bundle, and `loom instance
import` lands the bundle in another deployment that may already serve other teams, by a
plan the operator reviews first. Run both with the CLI where each deployment's servers
run, with their settings, or ask the servers to run them
([from the dashboard, the API or the SDK](#from-the-dashboard-the-api-or-the-sdk)). To
move a whole deployment onto new hosts, see
[moving a deployment](backup-and-recovery.md#moving-a-deployment) instead.

## What moves

| Moves                                                                                                                                                             | Stays behind                                                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Memory namespaces, with their settings, per-type settings, policies, guide and identity decisions                                                                 | Code-index and mirror namespaces, and collections: the target indexes the repositories again                                                                                                                                                 |
| Password accounts, with their argon2id hash, so the person signs in with their old password, and single sign-on accounts with their links under `sso_same_issuer` | Tokens, signing keys and the service accounts', bots' and connected accounts' credentials: the receipt lists each for its owner to set up again                                                                                              |
| Live grants, under the mapped subjects, with the import as `granted_by`                                                                                           | Pending join requests, open invitations (`grants.invite` links: an admin invites again on the target), revoked grants, groups and the grants of groups, agents and `everyone`, which collections hold                                        |
| Blacklist entries, before any content, each on the created namespaces it reaches                                                                                  | Conversations, session briefs, tasks, promoted shared memories, records, memory evidence, working memory blocks, memory links, category assignments and entity types: the manifest counts them per namespace                                 |
| Deletion refusals, after the content, so the target refuses what the source deleted                                                                               | Extraction policies (the org's own too), the conflict allowlist, ontology entries, profile schemas, memory webhooks, categories, record schemas and dataset approvals: the manifest counts them per namespace for the owners to set up again |
| Live memories with their validity, plus `created_at` and attestation in a created namespace                                                                       | Documents an end user wrote, which the target could not erase as theirs: the manifest counts them                                                                                                                                            |
| Documents with their originals, embedded again by the target's embedder                                                                                           | Knowledge sources with a remote, and the documents a registered source syncs again or a removed one retires, except recording transcripts: the manifest lists the sources to register again, and counts the documents                        |
|                                                                                                                                                                   | A memory's earlier versions and its deleted memories: on the target, its history and a rollback start at the imported version                                                                                                                |
|                                                                                                                                                                   | Embeddings, the alias map, the entity graph, caches, traces, rollups, the audit log and agent events: the target builds what it needs again                                                                                                  |

A namespace's settings move except those naming the source's services or rows:
`rerank_endpoint`, `classify_endpoint`, `budget_alert_inbox`, `reminder_inbox` and
`released_aliases` are cleared for the target's owners to set again. A created
namespace's own `retention_days` and `warm_days` land as `namespace.register` writes
them; their change times are the landing's time. A `warm_days` is cleared, and counted
as `warm_days_cleared` in the receipt, where no table of the target has the warm volume,
as on ClickHouse Cloud: a warm tier only moves rows between disks. On a ClickHouse-only
deployment (a server or chDB), where each namespace's value is a case of every table's
TTL, the plan refuses values that would render a TTL past the target's `max_query_size`.
A created namespace's memories, their search documents and vectors keep the source's
`created_at`, so they are written only once the installed TTL gives the namespace its
value where it is longer than the memory default (`LOOM_RETENTION_MEMORY_DAYS`) or the
search documents' default (`LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS`). The server's
reconcile pass installs it, so the target's server must be running with
`retention_reconcile_enabled`; an import that waits three reconcile intervals stops with
nothing of the content written, and a rerun resumes. The CLI on chDB, the only process
on its store, installs it itself, and stops unless its retention settings are the ones
the server last installed: run it with the server's settings file (for Loom Lite,
`LOOM_ENV_FILE=<data>/loom.env`). Imported memories and documents carry
`source_class=imported` and the importing command (`process:cli:instance`), or the
platform admin who asked the server for the import, as `actor`. A
document lands with its text and original, and its `ingested_at` is the import's time;
the source's record of how it extracted them (`format`, `parser`, `coverage`,
`artifact_sha256` and its ingestion) stays behind. `memory.bulk_set` embeds a merged
namespace's memories as it writes them; a created namespace's are queued for the
embedding worker as each batch reaches ClickHouse. Under the Postgres memory authority, a
batch whose publication was owed keeps the source's `created_at`, so its rows reach
vector search once the worker's walk over every memory reaches them, one slice of
`LOOM_REPAIR_SLICE_ROWS` rows a pass.

## Procedure

1. Finish the source's erasures: the export refuses while one has not completed. Under the
   Postgres memory authority it also refuses while a selected namespace has documents
   waiting for publication or held writes waiting for their verdict (the bundle carries
   committed memories only).
2. Stop writes to the source. The bundle holds the rows at the moment each section is
   read. An erasure requested while the export reads refuses the export at its end,
   which removes what it wrote. One the source runs after the export does not reach the
   bundle: export again, or run the same erasure on the target once the import finishes.
   Under the Postgres memory authority, keep the org active on the source until the
   `held_admission` worker has decided its held writes: no pass takes an inactive org's
   writes, and the export refuses while any waits.
3. Export, on the source:

   ```bash
   loom instance export --org acme --out ./acme-bundle
   loom instance export --org acme --namespace notes --out ./notes-bundle
   ```

   With `--namespace`, the bundle carries that namespace's content, and the account rows
   its grants and owner name, so the plan can place them, each with its blacklist
   entries and single sign-on links. Those accounts' own content, their per-type
   settings, policies, guide and identity decisions included, moves with a later export that selects them,
   which the target reads as the same landing. An org or namespace with nothing to
   export refuses the export. The manifest names the bundle's format version, and an
   import refuses a bundle of another: export with a build whose bundles the target's
   build reads, such as the same release.

   A bundle holds password hashes and `high` memories: it is written readable by its
   owner only, and is copied to the target whole, the way a database dump is. An export
   that stops on an error, Ctrl-C or SIGTERM removes what it wrote; one killed outright
   leaves files no import accepts, so delete that directory. Like a dump, the export
   writes no audit row per memory it reads.

4. Plan, on the target. The dry run reads the target, prints each decision and refuses
   the plan while anything is unresolved:

   ```bash
   loom instance import --bundle ./acme-bundle --map map.yaml
   ```

   Each problem says what settles it. Where a map entry does, the run prints the entries
   as YAML to copy into the map. The dry run builds every memory the bundle brings into a
   namespace it lands, as the run would write it, so one the target cannot store (a date
   past 2106, a value nested more than 100 arrays and objects deep, text the Postgres
   memory authority refuses, or in a merge a value past its `char_limit`) is named here,
   not part way
   through the run; it may name one the run would then leave out, such as a key the
   target holds. Under the Postgres authority it also names a document whose address
   holds text Postgres cannot store.

5. Apply the plan it printed. `--expect-plan` refuses to apply a plan that changed since
   the dry run, because the target or the map changed:

   ```bash
   loom instance import --bundle ./acme-bundle --map map.yaml --apply --expect-plan 5e25ef6da948b233
   ```

6. Hand out the receipt's `set_up_again` list (the source org's service accounts, bots
   and connected accounts, whichever namespaces the bundle selects), and register the
   repositories and knowledge sources the manifest's `left_behind` names. A source
   registered again writes its documents again, and keeps them up to date. A source
   removed with its documents kept writes them no more, so they move with the bundle,
   and a source retiring its documents takes them with it. A recording source lists only
   its last weeks of meetings, so its transcripts move with the bundle instead: they
   never change once written, and the source leaves each address it finds held as it is.

Imported memories do not retain capture provenance. Capture credentials are issued by
the destination deployment and apply to new writes there.

## From the dashboard, the API or the SDK

A token that wields `platform_admin`
([who wields platform_admin](../architecture/security.md#who-wields-platform_admin)) runs
the same export and import on the servers, on a deployment with auth on: **Deployment →
Instance transfers** in the dashboard, the `instance.*` operations, or the Python SDK's
`agent.instance`. Each request is a transfer the `instance_transfers` worker runs, one at
a time, as the admin who asked for it:

1. **Export** (`instance.export` with `orgs` and, optionally, `namespaces`): the worker
   writes the bundle and stores its tar in the deployment's ClickHouse, in 4 MiB parts,
   for `LOOM_INSTANCE_BUNDLE_RETENTION_HOURS` (72 by default) from when it is stored. The
   transfer is `ready` once it is stored, and `expired` once the retention runs out;
   download it with `instance.bundle.get_part`, part by part. An org no cell may hold is
   refused (422), as `loom instance export` refuses it: one longer than 2048 bytes, empty,
   `-` or `*`, or holding a NUL or a lone surrogate. A namespace name holding a lone
   surrogate is refused (422) too.
2. **Upload** the tar on the target (`instance.bundle.put_part`, from part 0; the last
   part may name the tar's SHA-256). The worker unpacks it, checks every file against the
   manifest, and the upload is `ready`, kept for the retention from its first part. An
   upload that takes no part for an hour, or one still taking parts when the retention
   runs out, is failed and its parts dropped.
3. **Plan** (`instance.import` with the stored bundle's id and the map file's YAML; a map
   that does not parse is refused at once): the transfer ends `done` with the plan's
   lines and digest in its `result`, and writes nothing; a plan with problems ends
   `failed` with them.
4. **Apply** with `apply: true` and `expect_plan` set to the digest reviewed. The
   receipt lands in the transfer's `result`.

```python
admin = loom.Agent(org="ops", api_key=PLATFORM_ADMIN_TOKEN, base_url=SOURCE)
t = await admin.client.instance.export({"orgs": ["acme"]})
t = await admin.instance.wait(t["id"])
await admin.instance.download(t["id"], "acme.tar")
```

The tar holds the bundle directory's files: `tar -cf acme.tar -C ./acme-bundle .` makes
one from a bundle the CLI wrote (the AppleDouble `._*` members macOS `tar` adds are
skipped), and `mkdir acme-bundle && tar -xf acme.tar -C acme-bundle` gives the CLI a
bundle downloaded from a server. A section record past 256 MiB, one that is not UTF-8 or
not a JSON object, or a record or manifest holding a lone surrogate (a `\ud800` to
`\udfff` escape) refuses the bundle, in the CLI as on a server: an export writes none,
and an import reads none. A part may be sent again after a server error or a cut
connection: it replaces its copy, and the last part of an upload that already ended
answers with the upload, or, once the upload failed, with its error (409). A first part
sent again starts another upload: the one it left stops taking parts and is dropped an
hour later, or, when that part was its last (a tar of up to 4 MiB), is stored too until
its retention ends. The SDK and the dashboard resend a part on their own.

A run needs room for the bundle twice, as files and as its tar, in
`LOOM_INSTANCE_TRANSFER_WORK_DIR` (the system temp directory when unset; the Helm chart
sets `/app/var/transfer-work` on the cache volume, sized by `cache.sizeLimit`). A
refusal (an erasure not yet finished, a plan that changed) fails the transfer with what
settles it; any other error runs it again, and a transfer stopped three times fails,
naming the error its last run stopped with. A run cut off by
`LOOM_INSTANCE_TRANSFER_MAX_PASS_SECONDS` counts as a stop; a run a rolling upgrade
holds back does not.

`instance.transfer.list` leaves out each transfer's map and result, which
`instance.transfer.get` has. `instance.transfer.delete` drops the stored bundle, the
map, the result and every earlier version of the transfer's row, and neither op shows
the transfer again; it is refused while a run holds the transfer, and a run cut off (its
process died) is deleted as a queued transfer is, keeping what an import wrote before
it. A delete stops only its own transfer: an import that already read the bundle goes on
to apply it. No answer of these ops is kept in the replay cache.

Under the Postgres authority a transfer is kept as a Postgres job, which a run claims by its
token instead of a named lease (`server/core/leases.py`): a delete is refused while a run
holds it, and an erasure that finds one waits out its run's lease before it drops the
bundle. A transfer queued before the upgrade to this version, or before a move from the
ClickHouse authority, is moved from the ClickHouse ledger into a job when the server boots,
keeping its id.

An erasure of any scope in an org deletes, in the same way, every transfer whose bundle,
map or plan names the org, and the stored bundle of each such import that began to
apply; a queued transfer ends unrun and leaves the list, a run under way ends with no
outcome, and what a run cut off since then stored goes at the worker's next pass. A
bundle an erasure of its orgs was requested for since its transfer began is dropped
before any part of it is served or imported. An import an erasure in an org its bundle
or map names was requested for since it was queued ends unapplied, with no map or plan.
An export or an import waits until every erasure in an org it names has completed and is
a few minutes old (503, `retry_after_s` 300), and an upload whose bundle holds such an
org fails: upload it again once each completes and is a few minutes old. A failed
erasure that has used up its attempts runs again only when an operator resumes it:
`loom erasure-re-verify` lists the failed ones, `--resume` runs each once more, and one
waiting for a replay after a restore runs with `loom reconcile`. An import already
applying when such an erasure is requested still writes the rest of its bundle, as any
write after an erasure lands: the worker logs the erasures to request again.

A session erasure, a writer's delete of one of their sessions, is an erasure of the org
too: it drops the org's stored bundles and fails a running export, upload or import,
whose refusal names `a session delete in <namespace> at <time>`. Run the transfer again
once the delete completes.

During a rolling upgrade, `instance.export`, `instance.import` and an upload's first
part answer 503 until every replica serves the transfer tables
([rolling upgrades](../architecture/rolling-upgrades.md)). `instance.export`,
`instance.import`, `instance.transfer.delete` and each `instance.bundle.put_part` and
`instance.bundle.get_part` write an audit row; the map file stays out of it.

## The map

```yaml
orgs: # source org: target org (default: the same name)
  acme: acme
sso_same_issuer: false # the source signed people in with this identity provider
namespaces: # "<org>/<namespace>": rule (default: create)
  acme/notes: { rename: notes-legacy }
  acme/lessons: { merge: lessons } # add grants: true to carry its grants too
  acme/scratch: skip
subjects: # "<org>/<subject>": rule
  acme/alice: u-alice-1a2b3c4d # the same person's account on the target
  acme/bob: { claim: bob-legacy } # a claimable account under another handle
  acme/user:42: keep # the same end user on the target
  acme/sa:ci-1a2b3c: drop
```

An `orgs` entry naming an org no cell may hold, as for an export, and an entry holding a
lone surrogate (a `\ud800` to `\udfff` escape) are refused by name, by `loom instance
import` and by `instance.import` (422). An org's name may hold `/`, so `instance.import`
takes a key to name each of its prefixes up to a `/` as an org, passing over an empty one,
`-` and `*`, which name none. It refuses (422) a key with another prefix no cell may hold,
and a map naming more than 10,000 orgs, counting those prefixes.

- **Created namespaces.** A namespace is created under its own name, or the name the map
  gives it, owned by the source's owner under the mapped subject; where the map drops
  that subject, or there is none, the import owns it, as the dry run says. The plan
  refuses a name the target already holds (a namespace or a released alias), a name in
  use there with no namespace row (it holds data, or a grant, a source, an erasure or a
  setting names it) and a name of the form single sign-on gives a person. Two source
  orgs landing in one target org may not bring the same name. In a target org that
  serves others, a namespace anyone in the source org could join at once lands with
  `join_policy: approval`, so a namespace admin approves each member of the target org
  who asks. Its rows name their verifier and locker, its policies and guide revisions
  their writer, and its identity decisions who made and who revoked each, under the
  mapped subject, and no one where the map drops it. Per-type settings, policies, the
  guide and identity decisions land with a created namespace only, from the bundle that
  brings its content. The alias map and its blocking keys, which the export leaves
  behind, are built again from the names each written batch of memories carries, as
  their writes built them; the one-time upgrade pass's entries do not move. Its grants land before its memories, so each write of
  memories reads the namespace's keys again just before it: a key someone writes there
  while the run goes on stays theirs.
- **Merged namespaces.** `merge` writes into an existing namespace through
  `memory.bulk_set`, so the blacklist, conflict surfacing, pinned peers and the skip of
  an unchanged restatement hold there, with every entry checked, oldest first, and none
  reinforcing a row.
  - **Held keys.** It only adds: a key the target namespace holds or has held under the
    same agent, user and session is left as the target has it. Under the `newest_wins`
    policy, where a same-key write retires the older rows in other sessions too, a key
    is also left alone where the target holds or has held it for the same user in any
    agent or session, or, for a row with no user, for anyone; a namespace definition,
    which no other write of its key retires, holds only its own row. Each write reads
    that again just before it, so a key the target's owners write while the run goes on
    stays theirs too.
  - **Rows of one key.** Of the rows the bundle brings that a write of one would retire
    (one key under one agent, user and session, across two merged namespaces too, and
    under `newest_wins` one user's rows of a key, or the rows of a key with no user),
    the newest by `valid_at` (its `created_at` where it has none), then the first in the
    bundle, lands, and the receipt counts the others as `memories_superseded`. Under
    `newest_wins` the rows with no user are written first, so a named row of the same
    key, which a later write with no user would retire, lands beside them, as the source
    served both. A namespace definition, which no other write of its key retires, is
    written before them.
  - **Conflicts.** Admission may still mark a target row a merged one contradicts as
    conflicted, and retire one: under `newest_wins`, a row that states the same
    attribute of the same subject with another value, unless the merged row is the older
    statement by `valid_at`, and, with the conflict resolver on, one it judges the
    merged row updates. The merge writes in calls of up to 500 rows, each oldest first:
    of two statements of one attribute in different calls the older can be written
    second, and then it retires nothing, so the pair stays as a conflict to review.
- **Refused rows.** A row the target's blacklist or the source's refusals refuse is left
  out, and the receipt counts it as `memories_refused`. The import checks each value
  whole against the target's regex patterns: no request waits on it, so the work budget
  that refuses a request's value too long to check does not bind it.
- **Merged rows.** The source's refusals that reach the source namespace refuse the rows
  it brings, and none is stored on the target's namespace. A merge writes the rows reads
  serve, active or conflicted (the target's admission judges the pair again): a row in
  another state, redacted, or past its expiry when the run starts, is left out (one that
  expires before its write lands with a one-second expiry), and pins and locks are not
  carried. A merged row's `created_at` is the import's; its validity, expiry,
  sensitivity and evidence are the source's, except the grade and references of a
  `cited` row, which name documents of the source and are left out. The target's
  sensitive retention window applies to a merged row as to any write there, and
  `memory.bulk_set` gives it the
  target's expiry action for the level it grades the row at, so the dry run names a
  merged row the source expires by an action other than deleting it when the target's
  differs: land its namespace as a created one, which keeps it. The reason recorded for
  an expiry is not carried. Admission may decline a memory (a pinned peer, or a
  restatement it folds into a row): the receipt counts it as `memories_not_admitted`.
  A memory whose key a
  [required regression suite](../architecture/regression-suites.md#a-batch-write) of the
  target covers is not written until the suite holds passing results for its text: the
  receipt counts it apart, as `memories_checks_required`.
  Under the Postgres authority a `memory.bulk_set` call that commits but whose
  publication to ClickHouse is owed is left to the delivery worker, and the run goes on:
  the receipt counts its entries as `memories_publication_pending`, as admission's
  answer for each is lost.
- **Deletion refusals.** The source's record of the values its users and erasures
  deleted (fingerprints, no text) lands once a namespace's memories and documents have,
  so the target refuses a later write of such a value as the source does (`forgotten`).
  A namespace's refusals, and those of its users there, land with it under the mapped
  user; a user erasure's apply to the mapped user across the target org. A dropped
  user's do not land. A merge stores only a named user's refusals, not a namespace
  erasure's nor those of rows with no user: the target namespace is not the source's to
  refuse for. A source row that a later deletion's fingerprint matches lands as the
  source served it. The receipt counts each source refusal of a namespace the run lands,
  and each of a user erasure in an org it lands in, as landed (`deletion_refusals`),
  held by the target already (`deletion_refusals_the_target_holds`) or left out
  (`deletion_refusals_left_out`). A source memory whose value the target's writers
  deleted is left out, since the deletion is theirs, and the receipt counts it as
  `memories_forgotten`.
- **Documents.** A document whose `source_uri` the target namespace holds or has held is
  left as it is, read just before its write, and of two namespaces merged into one, the
  first in the bundle brings an address both hold. Under the Postgres authority a
  document that commits but whose publication is owed counts as written, and the run
  goes on. A document whose address a
  [required regression suite](../architecture/regression-suites.md#every-write-of-a-document)
  of the target covers is not written until the suite holds passing results for its
  text: the receipt counts it as `documents_checks_required`, and the run goes on. A
  held copy does not take its address: a later copy of it, from another namespace
  merged into the same target, is tried. A document keeps the passages its original
  hid ([hidden text](../architecture/living-documents.md#hidden-text)), so agents on
  the target read it without them, as on the source; a bundle exported before Loom
  marked hidden text holds none.
- **Accounts.** A password account lands as a claimable one under its handle; a new
  handle for one may not start with `u-`, the prefix of single sign-on's names. A single
  sign-on account lands as the bullet below says.
  - **Refused handles and emails.** The plan refuses each of these and proposes a new
    handle or `drop`:
    - a handle the target holds as a namespace or a released alias;
    - a handle that already holds access there: a grant, a namespace, a token or a task
      names it, or a setting such as `LOOM_PLATFORM_ADMINS` does;
    - a handle in use there with no namespace row: a namespace of that name holds data,
      or a grant, a source, an erasure or a setting names it;
    - a handle the target revoked outright, in any org, which no token would sign in as,
      unless the source revoked that account too;
    - an email that already signs in on the target, as the owner of an active row whose
      contact it is;
    - an email another account of the bundle lands with, which single sign-on would
      refuse.
  - **Mappings.** Mapping an account onto a target account gives that account the source
    account's content and grants, and nothing proves a target account's contact email:
    map only the same person. A mapping names a live account, grant subject or namespace
    owner of the target org, never one the target deleted or revoked outright, under any
    spelling the gate folds onto it, nor an address the target's single sign-on refuses:
    one SCIM deactivated, or one whose account the target revoked. A mapped account's
    namespace is an ordinary one that lands as its `namespaces` entry says, by default
    under its own name, owned by the account it maps to. A `namespaces` entry for a
    claimed or dropped account refuses the plan: `claim` gives a claimed one another
    handle.
  - **Single sign-on accounts.** A single sign-on account has no password to prove the
    person, so it needs a mapping, or `sso_same_issuer: true` when both deployments use
    the same identity provider, which also carries its links. An account single sign-on
    made on the source lands as one it did not make on the target, so the target never
    gives back an owner grant the source revoked. With no password, its row stays an
    account only under a name of the form single sign-on gives a person, so a new handle
    for one keeps that form, and the plan proposes one that does.
  - **Revoked accounts.** An account the source revoked, by an operator or by SCIM,
    lands with no password, email or links, and its grants stay behind; nobody signs in
    to it, so the plan checks none of its emails. The grants to an address the source's
    single sign-on refuses for a revocation or a SCIM deactivation stay behind too, in
    any org of the bundle, and the plan refuses a map entry that keeps or maps one: an
    address SCIM deactivated, whatever account it reaches; one whose active account (the
    row naming it as its contact) is revoked by its name or owner; and, where no active
    row names it, one a revoked row names, deleted rows too, in any org of the source,
    as the export cannot tell which org single sign-on makes accounts in there. An
    enforced cell with SCIM on also refuses an address SCIM never provisioned; the
    bundle does not carry that rule, so the target's own provisioning decides.
  - **Revoked after a landing.** When the source revoked an account after an earlier
    bundle landed it as one that signs in, the plan refuses, whatever the map now does
    with it, until the target revokes that account
    (`loom revoke-token --subject <handle>`), which also ends the tokens and sessions it
    has had there since. The plan reads earlier landings only in the target org each
    source org lands in now. The revocation reaches the handle in every org of the
    target deployment; where another org has an account under it, deleting the landed
    account (`namespace.delete`) ends this refusal instead, but ends only its sign-in: a
    token it already holds keeps its grants until it expires. For a landing an earlier
    run did not finish, the plan then proposes another handle.
- **Subjects.** The plan decides the subjects a landing needs: a created namespace's
  grants, owner and end users, and whoever verified or locked a memory, wrote a policy
  or guide revision, or made or revoked an identity decision there; a merged one's end users, and its grant subjects when it
  carries its grants; none of a skipped one's. It also decides each end user a deletion
  refusal names: a point deletion's where its namespace needs its users, and a user
  erasure's in any case, since the erasure applies across the org, so a `--namespace`
  bundle asks about every user erased anywhere in the org. A grant to an email admits
  whoever proves the address at sign-in on the target, as on the source; it lands under
  the account that verified the address there, if one did (see Grants). A `user:`
  subject is kept in a target org only the import lands in. In one that serves others,
  or that two source orgs land in, it may name another person, so it needs `keep`, a
  mapping to another `user:` subject (an id: `user:-` and `user:` name no user), or
  `drop`. Its decision moves that end user's memories and deletion refusals too; two end
  users of one source org may not land as one. `group:`, `agent:` and `everyone` hold
  grants on collections only, so the plan refuses one on a moved namespace until the map
  drops it or maps it to a person's subject, and refuses a mapping onto one. `sa:`
  subjects are dropped, and `keep` on one is refused. A grant or owner that spells
  exactly one account of the bundle with its ASCII letters in another case is that
  account, as the source's gate folds them: the map may drop that spelling, and any
  other entry for it refuses the plan. Any other subject needs a mapping or `drop`. No
  grant of a subject the source revoked outright lands (an end user's revocation is
  `<org>/user:<id>`), and the plan refuses mapping one onto a target subject, who would
  gain its content. The target does not carry the revocation, so an end user the source
  revoked needs `keep` or `drop`: under `keep` the target's end-user tokens for its id
  read its rows again.
- **Grants.** A grant lands under the subject `grants.create` would write it under (a
  verified email's account handle). It is left out when the person already holds that
  role or higher there under a verified spelling, or a target admin revoked them there
  under any spelling the directory ties to the subject or on the row it would write. A
  person is matched as the gate matches them, with the ASCII letters of a stored
  subject folded to lower case and other letters left as they are. As with
  `grants.create`, a request to raise a grant the person holds there past the new role
  stays pending, and the grant answers any other request on its row, a request to join
  included; one under another spelling stays for the target's admins.
- A map entry that names no org, namespace or subject of the bundle refuses the plan.

## Running it again

An import that stops part way runs again with the same command. It plans the same digest
unless the target changed what the plan reads: a namespace someone created since in a
target org only the import landed in makes that org one that serves others, and the dry
run then shows the plan's new decisions. A namespace row an earlier run wrote takes two
of them: self-join by approval where it is open, and the owner the map now names in
place of the import's; anything else on it stays as the target has it, and no decision
opens it. Before it creates a namespace it writes an `instance.import` audit row naming
its source (`instance.import.merge` for a merge), and a later plan reads that row as
this source's landing, not as a collision, while the namespace row it finds is the one
the import wrote, with the source's `created_at`, and its owners have not deleted it: a
name someone took since is a collision. Once a namespace's content is written, an
`instance.import.done` row marks it, and later runs leave that namespace alone, so what
its owners deleted or revoked on the target since stays so. Within an unfinished
namespace, a run writes nothing the target holds already: no memory key (agent, user,
session and key) the namespace has held, deleted ones included, so a fact someone wrote
there before the rerun stays theirs, no document whose `source_uri` it has held, no
setting, policy, identity decision or single sign-on link it holds in any state, no guide revision where it
holds a guide (its highest revision is the guide), and no grant the person holds at that
role or higher, or was revoked from. Under the Postgres memory authority, what the
authority holds counts, its publication to ClickHouse owed or not. These rows live as
long as the audit log keeps rows (`LOOM_RETENTION_AUDIT_LOG_DAYS`).

An erasure that runs on the target while an import is unfinished removes what the target
holds then, and leaves no row for a later run to find: as after a
[restore](backup-and-recovery.md#undoing-changes-inside-a-namespace), run the same
erasure again once the import finishes.

## Related

- [Backup and recovery](backup-and-recovery.md): full backups, and moving a deployment
- [Single sign-on](sso.md#accounts): how a person claims a password account
