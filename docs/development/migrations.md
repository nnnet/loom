# Migrations

This page holds the rules for writing a migration. How a deployment applies them, and the upgrade and rollback steps, are in [upgrades](../operations/upgrades.md#how-migrations-run). [`schemas/README.md`](../../schemas/README.md) maps the `schemas/` directory and lists the operator tools.

## The journal and the ledger

- The schema is a journal of numbered SQL files in `schemas/migrations/`, applied in
  numeric-prefix order by `server/core/schema/migrate.py`. `000_migrations.sql` creates the ledger;
  `016_baseline.sql` is the starting schema; every later file is a delta.
- Each applied file is recorded in `loom._migrations` with the SHA-256 of its contents.
  A re-run applies only new files. A changed file is **checksum drift** and a file the
  repository no longer has is a **ledger-only row**; `loom migrate --dry-run --strict`
  (a CI step and the deploy preflight) fails on either. A file renamed with its text
  unchanged is not ledger-only: its SHA-256 names it, and it is recorded under the new
  name without running again.
- Every file addresses `loom.<table>` and `loom_telemetry.<table>`. The runner maps them
  to `LOOM_CH_DATABASE` and `LOOM_CH_TELEMETRY_DATABASE` as it sends each statement
  (`server/core/ch_names.py`), so the checksum is over the file as written. A database
  is compared by value as `currentDatabase()` or a bound name, never a literal `'loom'`
  (`tests/unit/test_ch_names.py`). A file that changes the key or TTL of a table whose
  name starts with `_`, or renames or exchanges one, also updates its row in [storage
  layout](../architecture/storage-layout.md) and the reshape guard of
  `tests/unit/test_storage_layout_rows.py`.

## Numbering

A file is named `NNN_description.sql`: three digits, or four from `1000` up. The runner
orders by the integer prefix, not the name (`server/core/schema/journal.py`,
`migration_order`), so `1030_x.sql` runs after `220_y.sql`. Take the number one above the
highest on current `origin/main`; of two open pull requests with one number, the one that
merges second renumbers its file. Two files with one number still apply, but in the
lexical order of their suffixes, which is not the order anyone intended.
`tests/unit/test_migration_numeric_order.py` fails on a file not named
`NNN_description.sql`, on a shared number, on a free number below a journal's last, and
on a file that takes one of the old free numbers it pins in the ClickHouse journal; `000`
stays free in the Postgres and router journals.

A file numbered below another that merged first runs out of order: a ClickHouse
database that already ran the higher file runs it afterwards, unlike a fresh install,
and a Postgres build that carries the higher file but not this one refuses to boot once
a newer build has applied it ([Postgres migrations](#postgres-migrations)). So a
backport to `release/X.Y` carries no migration: `main`'s number leaves a gap on the
release line, and the line's next number is already another file on `main`. The
numbering test catches the gap on a release line that carries the test; only review
catches the reused number. Such a fix ships in the next minor release.

## Rules for writing a migration

- **Never edit or delete a merged migration.** Deployments' ledgers hold its hash. A
  correction is a new file.
- **Additive only.** Add tables, columns, indexes, projections and views; drop a skip
  index or a projection no code under `server/`, `scripts/`, `bench/` or `dev/` names (the old build loses an
  optimisation, never a column); change codecs, defaults or table settings; widen types;
  extend an enum. Never drop or rename a table or a column, and never exchange tables.
  `tests/unit/test_migrations_additive.py` enforces this. Of views and tables it allows
  only `DROP VIEW IF EXISTS` of an insert-time materialized view and
  `DROP TABLE IF EXISTS` of a superseded table, each when no file under `server/`,
  `scripts/`, `bench/` or `dev/` names it: neither a serving build nor an operator tool
  (they run against the production service) reads it. `CREATE OR REPLACE TABLE` and
  `REPLACE TABLE` are exchanges too: ClickHouse swaps in a new table and drops the old one
  with its rows. The test allows one only by file name with the reason
  (`REVIEWED_REPLACES`). Migration 181 is one: it replaces the KeeperMap
  `loom.oauth_signin_state` on the same Keeper path with the same columns to change its
  key limit, and the keys live in Keeper, so every key stays. Narrowing a type is a review
  question, since a regex cannot tell it from a widening.
- **Retire a column in two releases.** First ship a release whose code no longer reads or
  writes it; drop it only once no serving build names it.
- **Every writer carries a new column.** Adding a column to `loom.memory` or
  `loom.shared` means updating the row builders in
  `server/memory/store/rows.py` (`build_memory_version_row`,
  `build_embedding_row`) and every projection that feeds them in the same change:
  these are `ReplacingMergeTree(version)` tables read with `FINAL`, and a version row
  that omits a column silently zeros it for every reader. A new `loom.memory` column must
  also be added to `loom.memory_versions` and to the `memory_versions_mv` view's `SELECT`
  in the same migration, or the history stops recording it
  (`tests/unit/test_memory_versions_schema.py` compares the column lists).
- **A table that can hold memory content** also needs an erasure saga step and a
  residue-census row (`server/erasure/store/census.py`, `_CENSUS`);
  `tests/unit/test_every_table_is_classified.py` fails on a new table that is in no list
  ([adding a table](adding-a-table.md)).
- **Engine-portable DDL.** Declare vector columns `Array(BFloat16) CODEC(NONE)`; where
  the `Quantized` codec can be on the runner creates them coded
  ([gated settings](../architecture/clickhouse.md#gated-clickhouse-settings)). Use plain
  `MergeTree` engine names, which ClickHouse Cloud runs as `SharedMergeTree`.

**Why additive.** The build that was serving before a migration ran must still read and
write every table it knew afterwards. That makes a blue/green rollback a proxy swap
instead of a schema rollback, and lets the old colour keep serving while the new one
applies migrations at boot. The price is paid here: two releases to retire a column, and
rebuilds instead of `ALTER` for key changes.

## Runner directives

A migration file can carry comment directives the runner reads:

| Directive                           | Effect                                                                                    |
| ----------------------------------- | ----------------------------------------------------------------------------------------- |
| `-- loom: tolerate-error <code>`    | the file survives one named server error (for example a setting only some servers accept) |
| `-- loom: rebuild-if-empty <table>` | declares a target sort or partition key for `<table>` (below)                             |
| `-- loom: baseline covers N`        | the file replaces every file numbered N or lower that the repository no longer carries    |
| `-- loom: view-cutover loom.<view>` | changes a refreshable view's query with no refresh racing it (below)                      |

**View cutovers.** A file that declares `-- loom: view-cutover loom.<view>` hands its
`INSERT` statements and the view's `ALTER TABLE ... MODIFY QUERY` to
`server/core/schema/view_cutover.py`. It pauses the view (`SYSTEM PAUSE VIEW`, which lets
a running refresh finish), or on a Shared or Replicated database, where any replica may
refresh it, stops it on every replica (`SYSTEM STOP REPLICATED VIEW`). It waits until no
replica runs a refresh, or on a Shared database with `LOOM_CH_CLUSTER` empty until the
connected server runs none, at most `LOOM_MIGRATE_VIEW_DRAIN_TIMEOUT_S`. It then runs the
statements in file order unless the view's query already outputs the new query's columns,
and starts the view again. The new query must therefore change the view's output columns:
one that changes only the query's logic would be taken as already run and skipped. A failed
file leaves the view stopped, and a retry stops, drains and checks again, so the statements
must be safe to run twice.

**Baselines.** A baseline is numbered N, after the newest file it replaces. A fresh
database runs it. A database whose ledger holds file N records it without running and
keeps the replaced rows, which strict mode reports as superseded rather than as errors. So
a squash needs no hand edit of any ledger, and a build from before it still finds all of
its own files applied. A database whose ledger holds some replaced files but not file N
stopped partway: `loom migrate` refuses it (`stranded`) and changes nothing, since running
the baseline would skip the files it lacks and recording it would claim their schema.
Apply the missing files with a build from before the squash, then migrate again. Squash at
a release, not per change; the squash builds the baseline from `schemas/schema.sql`
(the dump body without the objects the files it keeps create), adds the numbers it frees
to the numbering test's pinned set ([Numbering](#numbering)), and proves it on a fresh
server, on a fully migrated ledger and on a partway one.

The runner also adapts statements at apply time without changing the files or their
checksums: it drops the experimental NLP flag where the server forbids it, creates vector
columns with the `Quantized` codec where it can be on, dropping a general codec chained
after it where `allow_suspicious_codecs` cannot be (`server/core/schema/vector_codec_ddl.py`),
creates every view under the user running the migration (`DEFINER = CURRENT_USER`: the dump
names its own user, which another server may not have), under the Postgres authority leaves
out the partition key of the memory tables and of the tenant-partitioned tables without a
vector index ([partitioning](../architecture/clickhouse.md#partitioning-and-ttl)), and waits
for every mutation a file issues before recording it (`LOOM_MIGRATE_MUTATION_WAIT_S`).

**Block-number columns.** A lightweight `UPDATE` needs `enable_block_number_column` and
`enable_block_offset_column` on its table, which `032_table_settings.sql` and
`171_retention_stamps.sql` set with `ALTER TABLE … MODIFY SETTING`. ClickHouse 26.11.16
takes the two settings only in `CREATE TABLE` and refuses that statement (code 36). The
runner sends it as written and, on that refusal, looks at the table
(`server/core/schema/block_columns.py`). A table that carries both settings is left
alone. An empty one is exchanged for a twin created from its own DDL plus the two
settings, the way [a sort-key rebuild](#changing-a-sort-key-or-a-partition-key) swaps an
empty table. One that holds rows keeps its layout and the file records: a retention
restamp of that table runs as an `ALTER … UPDATE` mutation, and `loom doctor` names the
table on its `block_number_columns` line.

**Long mutations.** A statement that mutates a loom table (`ALTER TABLE … UPDATE`,
`DELETE`, `MATERIALIZE …`, a `DELETE FROM`) goes out without waiting; the runner finds
the mutation it started in `system.mutations` by its command and polls it until it is
done, before the next statement. On a table that is not replicated the read right after
the statement is final. On a replicated or shared table the runner looks for up to
1.75 s, then reads once more before the file is recorded, at least 2 s after the file's
last statement that showed no mutation. A run that times out leaves the mutation running
and the file unrecorded, and the next run waits on that mutation instead of issuing the
statement again; a statement whose earlier mutation is done, or that was edited since,
is issued again. Put a mutating command in a statement of its own: a statement that also
holds a metadata command (`ADD INDEX …, MATERIALIZE INDEX …`) is issued again on a
rerun, since `system.mutations` leaves the metadata command out. A failed mutation stops
every run until its cause is fixed and it is removed with `KILL MUTATION`; the next run
then issues the statement again.
`parts_to_do` in `system.mutations` shows how far a mutation has got.

**Pre-checks.** A file that must not run while the data holds something the file alone
cannot see registers a check in `server/core/schema/prechecks.py`, keyed by its name
without the number, so a renumbered file keeps it. The runner runs the check before the
file, a dry run included; a check that refuses stops the run with its message and runs
nothing of the file. `097_mirror_names_reserved.sql` uses one: it refuses while a
namespace of the reserved mirror form is registered or holds live rows.

## Changing a sort key or a partition key

ClickHouse changes neither in place, so a migration declares the target and the table is
rebuilt, never altered:

```sql
-- loom: rebuild-if-empty code_test_facets
CREATE TABLE loom.code_test_facets ( ...every column, unchanged... ) ... ORDER BY (...);
```

That statement is the only copy of the target DDL. The runner
(`server/core/schema/table_rebuild.py`) compares the live table's `sorting_key` and
`partition_key` with it: a match records the file, an empty table (a fresh install) is
exchanged for a twin with the target DDL on the spot, and a table with rows fails the boot
with a message naming the tool. A boot never copies rows, except on chDB
([Loom Lite](../architecture/loom-lite.md)), which ships no tool: one process opens the
store and nothing else writes while it boots, so the runner copies the rows into the twin
and swaps it in. On a deployment with data, the operator runs the tool first, one table at
a time:

```bash
python -P -m scripts.ops.table_rebuild --table code_test_facets --dry-run
python -P -m scripts.ops.table_rebuild --table code_test_facets --yes
```

Every changing action (`--yes` alone, `--rollback`, `--drop-pre-rebuild`) prints the
ClickHouse it talks to and its plan, and changes nothing without `--yes`. The tool copies
every row (not FINAL) into `loom.<t>_rebuild` in bounded batches, copies the parts written
meanwhile, checks the row count under FINAL and the newest version of a sample of keys,
swaps with `EXCHANGE TABLES`, and keeps the old table as `loom.<t>_pre_rebuild` for
`--rollback` until `--drop-pre-rebuild`. It refuses to swap, keeping the twin, when an
`ALTER` changed the live table during the copy: exit 6 for one ClickHouse runs as a
mutation (dropping, renaming or retyping a column, dropping an index, a TTL), exit 3 for
one that only moves its metadata time (an index, a setting, a column's default or codec).
An added column fails the copy (exit 1, no swap), or the run exits 3 after the last verify
pass. A rebuild does not carry an `ALTER` over: restate it in the target statement, then
rerun with `--restart`. It also refuses a table no migration declares.
`loom migrate --dry-run --strict` fails while a declared table still holds rows in the old
layout, so the deploy preflight catches a skipped step.

The target keeps the table's columns (so the swap is additive), and its sort key keeps the
old key's columns, reordered: that key is also what a `ReplacingMergeTree` merges on. The
target states a vector column plain; the twin takes the live column's type and codec
(`table_rebuild.twin_ddl`), which the install decided. A key with other columns merges other
rows and is listed with its reason in `tests/unit/test_migrations_additive.py`. Name the
rebuild in the release notes as an operator step
([release process](./release-process.md#release-notes)).

No migration rebuilds a table of `UNPARTITIONED` (`server/core/schema/partition_layout.py`,
checked by `tests/unit/test_partition_layout.py`): the runner sends a target as written, so
on a deployment created under the Postgres authority it would bring back the partition key
the runner left out.

A rebuild of a `code_*` table stalls repository retirements from the start of the copy until
the rollback copy is dropped. `code_index.purge` deletes from every `code_*` table keyed by
org and namespace, the twin and the rollback copy included. A purge's delete on the live
table during the copy makes the tool refuse the swap (exit 6) after the whole copy. After
the swap the purge's mutation on `<t>_pre_rebuild` does not run while that copy's merges are
stopped, so the erasure waits until `--drop-pre-rebuild`. Say so in the release notes too.

## Postgres migrations

`schemas/pg_migrations/NNN_*.sql` follow the same rules: numbered, additive, never
edited once merged, and every `CREATE`, `ALTER` or `DROP` of a table names
`loom.<table>`, except a rename's new name, where Postgres takes no schema
(`tests/unit/test_storage_layout_rows.py`). A boot applies them under a Postgres
advisory lock, each ordinary file in one transaction with its ledger row. A migration waits at
most 5 s for a table lock (`lock_timeout`, then retried), so an `ALTER` never queues
every query of the table behind a long transaction. A build serves a ledger that holds a
later build's files, with a warning naming them; a ledger file it does not carry
numbered at or below its own last file, or one whose checksum changed, refuses the boot.

Ordinary files run in one transaction, so they build no index on a table that
already ships: a transactional build blocks writes until it ends. An index on a
table introduced by the same release may be transactional because that table is
small wherever the file runs (`010_revision_delivered_at.sql`).

For an existing table, the shared Postgres runner accepts only this online file
form, in either the cell or router journal:

```sql
-- loom:online-index loom_router.placements_by_cell_org ON loom_router.placements (cell, org)
CREATE INDEX CONCURRENTLY placements_by_cell_org ON loom_router.placements
USING btree (cell COLLATE "C", org COLLATE "C");
```

The declaration and statement must name the same schema, table, index and
ordered keys. A key is an ordinary identifier or one text field of a jsonb column,
written `(row->>'updated_at')` (`021_memory_current_newest_live.sql`). Only a
non-unique btree is accepted, and a key names no collation other than
`COLLATE "C"`. A partial index ends the declaration and the statement with the
same `WHERE` predicate on one line (`019_memory_deliveries_owed.sql`), made of
letters, digits, `_`, `(`, `)`, `<`, `>`, `=`, `'`, `:` and `->>` between single
spaces. Other expressions, included columns and additional statements are
refused before the ledger changes. This is not a general escape from
transactional migrations.

An online index is retired by a later file of this form alone, which drops it
concurrently (`054_drop_memory_current_newest_live.sql`):

```sql
-- loom:drop-online-index loom.memory_current_newest_live
DROP INDEX CONCURRENTLY IF EXISTS loom.memory_current_newest_live;
```

It names an index an earlier file declares, else the journal is refused before the
ledger changes. The runner runs it as it builds an index, under the online key with no
lock timeout, and records it. The file that built the index stays in the journal and is
never built again: a database that has not run it records it without a build, and no
boot checks its index.

The runner takes session advisory locks by retrying `pg_try_advisory_lock`, with
no transaction or snapshot between attempts. It releases the ordinary migration
key before acquiring a separate schema-scoped online-index key and running
concurrent DDL. A shipped blocking migrator can therefore finish its unchanged
journal while the index waits for old snapshots. After the build finishes, the
runner reacquires the ordinary key, records the file's checksum in the existing
ledger and commits a WAL-message fence. Later files wait for this ledger entry.

Catalog validation checks the table, ordered columns, btree method, predicate,
absence of constraints, and valid/ready state, and that each text key is indexed
with the C collation, from its column's own collation or the statement's clause.
The keys and predicate of an index with a jsonb field key or a predicate are
compared as the server prints them, the declared ones from an index on an empty
temporary copy of the table, made in a transaction that is rolled back, so a
Postgres major upgrade that prints them differently refuses nothing. Because the
check runs on every boot of a build carrying such an index, the migration role
needs the `TEMP` privilege on the database, and each boot briefly takes an
`ACCESS SHARE` lock on the indexed table, bounded by the session's
`lock_timeout` and retried as an ordinary file is. The copy is made only for an
index that matches in every other field. A matching incomplete index is dropped
concurrently and rebuilt; a different same-named object refuses without being
dropped. A recorded but absent or invalid index refuses as corruption. Even when
every file is recorded, a build carrying an online file validates its index and
acknowledges a fresh WAL fence: a primary-visible ledger row after a cancelled
synchronous COMMIT is insufficient. An interrupted build, drop or ledger write
is retried from catalogs and the existing ledger, without a separate job table.
A killed migrator's session (a cell's boot or `loom router migrate`) ends through
its dead-client startup parameters, so the next run takes the online key within
about a minute. Cancellation terminates the migration session before asyncpg
can wait indefinitely on rollback.

The router's dedicated migration connection has no statement timeout; its
serving pool retains its statement limit. The runner preserves a borrowed
connection's statement budget, including a stopped restore command's deadline.
Concurrent DDL runs with no lock timeout, since its lock blocks no reader or
writer, and can be interrupted and retried without changing the file checksum.

## Schema dump and check

`schemas/schema.sql` is the dumped result of applying every migration: read it to
understand the current shape, never hand-edit it. After a migration change, regenerate it
against a fresh ClickHouse of the release CI tests (`clickhouse/clickhouse-server:latest`):

```bash
bash dev/ci_start_clickhouse.sh     # that image with Loom's server config
make migrate
make schema-dump                    # rewrites schemas/schema.sql only when the dump differs
make schema-check                   # exit 1 with the head of the diff; writes nothing
```

A dump that fails leaves the file as it was. Another ClickHouse version, a server where the
`Quantized` codec or its `LZ4` chain cannot be on, or a database holding rebuild twins dumps
differently, which is why the pinned container matters. Internal tables (`_migrations`, names with a leading `_` or `.`)
are left out. CI's `schema-check` job replays every migration on a fresh server, runs the
strict dry run, then `make schema-check`.

CI follows `latest`, so a new ClickHouse release that prints DDL differently turns
`schema-check` red with no Loom change. Read the diff the job prints: when it is only
formatting, run the four commands above (they pull the new release) and commit
`schemas/schema.sql` on its own. A change in meaning (a type, a default, an engine
setting) is a ClickHouse behaviour change to look into before dumping over it;
`LOOM_CLICKHOUSE_IMAGE=clickhouse/clickhouse-server:A.B.C.D` runs the commands above on
the last release that dumped cleanly, to compare.

## Checklist

1. Take the number one above the highest on current `origin/main`; write the file
   additively.
2. Update the row builders, `loom.memory_versions`, the erasure census and the analyzer
   cases if the change touches them.
3. `make migrate` against a local ClickHouse, then `make schema-dump` and commit
   `schemas/schema.sql` with the migration.
4. `make test-unit` (the additive, numbering and schema-classification tests) and the
   integration suite for the paths that read the new shape.
5. Note any operator step (a rebuild, a backfill) for the release notes.

## Related

- [Upgrades](../operations/upgrades.md): how the runner applies files on a deployment
- [ClickHouse](../architecture/clickhouse.md)
- [Schema reference](../reference/schema.md)
