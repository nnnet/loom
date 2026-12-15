# Entity identity

Which stored entity names a read treats as one entity, and how a person corrects it. This page
explains the two layers identity is made of, how a read combines them, how `entity.decide` records
a decision and `entity.history` lists them, and how the dashboard drives both. Caller behaviour is
in [a name's cluster](../features/entity-graph.md#a-names-cluster) and
[correcting identity](../features/entity-graph.md#correcting-identity).

| Term         | Meaning                                                                                                                            |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Name         | A stored entity name, in its canonical form (`canonical_entity_text`). Rows store each name as written.                            |
| Map row      | One row of `loom.entity_canonical_map`: a name points at one canonical name, its head, or at itself.                               |
| Star         | A head and the names that point at it.                                                                                             |
| Decision     | One person decision in `loom.entity_decisions`: `same`, `different` or `not_entity`, in force until revoked.                       |
| Cluster      | The names a read treats as one entity: stars after the cuts of `different` decisions, joined by `same` decisions.                  |
| Display name | The name a cluster is shown under: the `keep` side of its newest `same`, else the head of its star with the largest summed degree. |

## Two layers, combined on read

The machine layer is the alias map. The resolver (`server/memory/app/entity_resolution.py`) maps a
name once, when a write first brings it: it joins a stored name its blocking keys
(`loom.entity_name_keys`) make a candidate, or maps it to itself. It never rewrites an existing map
row. The person layer is the decision log. A read combines the two for the names it gathered and
nothing else. No combined state is stored, so a revoke is exact, a decision needs no rewrite of any
memory or graph row, and an erasure cannot leave a wrong cluster behind.

`loom.entity_decisions` is a `ReplacingMergeTree(version)` keyed `(org, namespace, name,
decision_id)`: one row per name a decision names, so a read by name is a primary-key read. A revoke
inserts a new version of each row of the decision. The table also holds the one-time pass's
`upgrade_separated` entries and its `pass_summary` row, which change no read
([the one-time identity pass](../features/entity-graph.md#the-one-time-identity-pass)).

## The gather

`server/memory/app/identity.py` gathers the identity of the names a read asked for. Each round
reads, concurrently, the forward map rows, the members that point at a gathered name (the
`by_canonical` projection of the map) and the decisions naming the round's new names. Canonicals,
members and `same` decisions add names; rounds repeat until no name is new, or until 1,024 added
names or 8 rounds cut the gather, which then reads the `not_entity` decisions of the names no round
read and marks the answer `identity_capped`. The whole gather runs in a 50 ms slice
(`LOOM_LATENCY_BUDGET_MULTIPLIER` scales it); a read error or the end of the slice answers each name
as written with `identity_unavailable` in `degraded`.

The algebra (`server/memory/domain/entity_identity.py`, pure) then:

1. follows each name's map rows for at most three hops and folds back (`star`), stopping before a
   join the identifier gate refuses, so a chain a race left still reads right;
2. applies each `different` in decision order: of two names that read one head, the one that is not
   the head leaves alone (`cut`);
3. joins clusters by each `same` in decision order, unless a `different` in force would end inside
   the union: a `different` always wins (`clusters`);
4. marks the names a `not_entity` hides; they stay in the structure, so the other members of a
   partly hidden cluster stay one cluster.

A read matches at most 256 names of a cluster, the asked name first. Names a result reaches that
the gather never read (a walk's far sides, the taxonomy's community names) are checked for
`not_entity` in one more read (`hidden_among`).

## Reading a decision just made

A plain read on ClickHouse can miss a row another replica inserted a moment earlier. `entity.decide`
lands the namespace's identity key before it inserts its rows. Every read of decisions reads the
keys of its namespaces once, concurrently with its first round; where a key landed within
`LOOM_CH_READ_YOUR_WRITES_WINDOW_S`, that namespace's decisions are read again, and in later rounds,
with sequential consistency. A read that starts after `entity.decide` answered therefore shows the
decision on any replica. Map reads stay plain. `namespace.taxonomy`'s kept answer is keyed by the
namespace's decision version, so a decision makes the next call compute it again.

## `entity.decide`

`server/memory/app/entity_decide.py` validates the names, then gathers both with every statement
sequential (a strict gather: an unreadable identity answers 503 `identity_unavailable` and writes
nothing). The checks read the clusters it gathered: `identifiers_differ` for two commits or
versions, `identifier_mismatch` unless acknowledged, the decisions in force a `same` or a
`different` would contradict (409 with `blocking_decisions`), and a capped gather (409
`cluster_too_large` for `same` and `different`). The preview compares the clusters with and without
the decision (`with_decisions`) and counts, concurrently within 150 ms, the facts and memories per
name, the single-valued values that stop being current, the entity types and the rows a separation
cannot reach; a count the slice ends before is null and named in `preview_incomplete`.

A commit writes its audit row, lands the identity key and inserts the decision rows under committed
insert settings, bounded by 5 s so they land inside the read-your-writes window. The decision id is
a UUIDv5 of the org, namespace, kind, names, `keep` and generation (how many decisions of that kind
those names have had), so a retry or two admins at once write one decision and a decision revoked
and made again gets a new id.

The op's declaration names where a namespace admin decides identity (`Operation.refused_instead`).
The shared role gate (`gates.authorize`) ends its refusal with that text when the caller reads the
namespace (`authz.reads_for_wording`), so the HTTP 403 and an MCP role refusal carry it alike. A
caller the gate keeps out of the namespace gets the refusal unchanged, so it learns nothing about
the namespace. MCP keeps the op off (`OP_NOT_ON_MCP`), and its refusal builds its text from the
same field.

## `entity.history`

By `entity`, it answers the name's cluster (at most 50 members, the asked name first, then by
degree, with `members_total`), the decisions naming any name of the cluster, the automatic joins
the algebra placed in a star, each with the person decision in force that applies to it
(`join_decision`), and the upgrade's separations. By `prefix`, it reads the name keys of whole
names and of path segments and words, ranks whole-name matches first and then by degree, and
gathers the top 20 to list each one's other members. Without either, it pages the namespace's
lists: decisions by `(name, decision_id)`, separations by the same key with their per-reason counts,
and joins lowest confidence first within one window of the map. Each list pages with its own
position in one `next_cursor`, signed with the filters it was made under, so paging or filtering one
list never moves another.

## The dashboard

`frontend/src/api/entity.ts` holds the calls; `frontend/src/lib/entityIdentity.ts` holds every word
the surfaces print and the list merge, pinned by its test.

| Surface               | File                                 | Reads and writes                                                                                                             |
| --------------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| Identity section      | `views/explorer/IdentitySection.tsx` | `entity.history entity` on selection; the decision dialog for each control                                                   |
| Graph search notices  | `views/explorer/notices.ts`          | the walk's `identity` block; `entity.history entity` for **Revoke all**                                                      |
| Entity chip           | `components/EntityChipIdentity.tsx`  | `entity.history entity` when the popover opens                                                                               |
| Decision dialog       | `components/EntityDecisionModal.tsx` | `entity.decide`: the dry run, then the commit; a batch runs each name's, 4 at a time, 50 names at most                       |
| Name picker           | `components/EntityNamePicker.tsx`    | `entity.history prefix` with `only: "matches"`, from 2 characters, 200 ms after the last keystroke                           |
| Entity identity panel | `views/EntityIdentityPanel.tsx`      | one `entity.history` call per list, `namespace.taxonomy` for the Names list under 2 characters, `memory.health` for the pass |

The dialog is a lazy chunk. Every surface that records decisions mounts a host for it
(`components/entityDecisions.tsx`); a toast's **Revoke…** tells the surface that raised it only
while that surface's host is mounted. One that outlives its surface opens in the newest host still
mounted, or else on Settings → Structure, and the Entity identity panel reads its lists again after
such a commit it hosts. Controls ask `callReason` (`entity.decide` is an admin's op,
`entity.history` a viewer's), and an `UNKNOWN_OP` or `SCHEMA_PENDING` answer from a server a release
behind turns them off with the rollout line. A commit made from one of the panel's lists patches its
rows from the answer, then reads the list's first page again behind them and merges it by the list's
order (`mergeReRead`): shown rows up to the answer's last position give way to the answer's, later
rows stay, and **Show more** keeps the cursor of the furthest row shown. A batch sends only the names
whose dry run is not already in force, and counts and offers to revoke only the decisions its
commits applied. After a commit in the Graph, the canvas walks again (`afterDecision` in
`views/explorer/notices.ts`) from the current seed, or from the node it lands on when the seed was a
name of the changed cluster: the joined node after a `same`, the node the Inspector showed after a
`different` or a revoke, and what is left of the node after a `not_entity`, or nothing once every name
of it is hidden. In path mode the path is read again and selects the same node when the path holds
it.

## Erasure and upgrades

Decisions are namespace policy, like the ontology. A user erasure keeps every decision the user made
or revoked in force: it sets `actor` and `revoked_by` to `<erased>` and empties the reasons
(`entity_decisions.scrub`), and the dashboard shows that actor as "a removed account". A namespace
erasure deletes the namespace's decisions (`entity_decisions.delete`).

A build that predates identity decisions ignores `loom.entity_decisions` and answers both ops with
`UNKNOWN_OP`, which the dashboard reads as the rollout. What it does with decisions, and what an
erasure it runs leaves, while it serves beside this one is in
[rolling upgrades](rolling-upgrades.md).

## Related

- [Entity graph](../features/entity-graph.md): the caller's view.
- [Memory architecture](memory-architecture.md#entity-identity): where identity sits among the projection writers.
- [Rolling upgrades](rolling-upgrades.md).
