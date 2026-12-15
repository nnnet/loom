"""Inventory cell control SQL writers and the shared boundaries they must retain.

This recognizes Python string literals (including adjacent literals) and f-strings. It is a
source change gate, not a proof for arbitrary generated SQL; backend/session behavior
is exercised against Postgres in test_cell_control_fence.
"""

from __future__ import annotations

import ast
import re
from collections import Counter
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
# Include immutable placement writes: their exemption must remain explicit.
TABLES = r"(?:loom\.(?:cell_self|cell_first|tenancy_mode)|loom_router\.[A-Za-z_]+)"
TARGET = rf"(?:{TABLES}|loom(?:_router)?\.\{{[^}}]+\}}|\{{[^}}]+\}})"
WRITES = re.compile(
    rf"(?:^|;|[()])\s*(INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?|"
    rf"ALTER\s+TABLE(?:\s+IF\s+EXISTS)?|CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?|"
    rf"DROP\s+TABLE(?:\s+IF\s+EXISTS)?)\s+({TARGET})"
    rf"|(?:^|;|[()])\s*((?:CREATE|DROP)\s+TRIGGER)\b[^;]*?\bON\s+({TARGET})",
    re.IGNORECASE,
)


def mutations(sql: str) -> list[tuple[str, str]]:
    sql = re.sub(r"--[^\n]*|/\*.*?\*/", "", sql, flags=re.DOTALL).replace('"', "")
    return [(" ".join((a or c).upper().split()), b or d) for a, b, c, d in WRITES.findall(sql)]


class Inventory(ast.NodeVisitor):
    def __init__(self) -> None:
        self.scope: list[str] = []
        self.writes: Counter[tuple[str, str, str]] = Counter()
        self.functions: dict[str, ast.AST] = {}

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        self.scope.append(node.name)
        self.functions[".".join(self.scope)] = node
        self.generic_visit(node)
        self.scope.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    def record(self, sql: str) -> None:
        for verb, target in mutations(sql):
            self.writes[(".".join(self.scope), verb, target)] += 1

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str):
            self.record(node.value)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        self.record(
            "".join(
                str(part.value)
                if isinstance(part, ast.Constant)
                else "{" + ast.unparse(part.value) + "}"
                for part in node.values
            )
        )
        # Do not count each f-string fragment as another SQL statement.


def inventory(source: str) -> Inventory:
    found = Inventory()
    found.visit(ast.parse(source))
    return found


def test_repository_cell_control_writers_are_classified():
    actual = {}
    for path in (ROOT / "server").rglob("*.py"):
        writes = inventory(path.read_text()).writes
        if writes:
            actual[str(path.relative_to(ROOT))] = dict(writes)
    expected = {}
    for group in (GUARDED_WRITERS, EXEMPT_WRITERS, GENERIC_SQL_EXCLUSIONS):
        for path, entries in group.items():
            expected.setdefault(path, {}).update(entries)
    assert actual == expected


def test_cell_control_migrations_are_classified():
    actual = {}
    for path in (ROOT / "schemas").rglob("*.sql"):
        writes = Counter(mutations(path.read_text()))
        if writes:
            actual[str(path.relative_to(ROOT))] = dict(writes)
    assert actual == MIGRATION_WRITERS


# Entries name every sink, including nested callbacks and dynamic table expressions.
# A new sink, including another statement in an existing owner, requires classification.
GUARDED_WRITERS = {
    "server/cli/cell_update_pg.py": {("write.change", "UPDATE", "loom.cell_self"): 1},
    "server/cli/cell_attach_pg.py": {("_mode_transaction", "UPDATE", "loom.tenancy_mode"): 1},
    "server/cli/cell_control.py": {
        ("backout.clear_state", "ALTER TABLE", "loom.cell_first"): 3,
        ("backout.clear_state", "DELETE FROM", "loom.{table}"): 1,
        ("backout.clear_triggers", "DROP TRIGGER", "loom.{table}"): 1,
    },
    "server/cli/cell_restore_pg.py": {
        ("state.write", "INSERT INTO", "loom.cell_first"): 1,
        ("state.write", "INSERT INTO", "loom.tenancy_mode"): 1,
        ("state.write", "INSERT INTO", "loom.cell_self"): 1,
    },
    "server/cli/cell_prepare.py": {
        ("_write_rows.write", "INSERT INTO", "loom.cell_first"): 1,
        ("_write_rows.write", "INSERT INTO", "loom.tenancy_mode"): 1,
        ("_write_rows.write", "INSERT INTO", "loom.cell_self"): 1,
    },
    "server/router/directory.py": {
        ("update_addresses.change", "UPDATE", "loom_router.cells"): 1,
        ("set_administration.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("set_limit.change", "UPDATE", "loom_router.cells"): 1,
        ("rotate_credential.change", "UPDATE", "loom_router.cells"): 1,
        ("claim.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("_configuration_commit", "INSERT INTO", "loom_router.placements"): 1,
        ("_configuration_commit", "INSERT INTO", "loom_router.audit"): 2,
        ("_configuration_commit", "UPDATE", "loom_router.cells"): 1,
        ("attach_begin.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("_insert_placements", "INSERT INTO", "loom_router.placements"): 1,
        ("attach_place.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("attach_place.change_locked", "INSERT INTO", "loom_router.audit"): 1,
        ("attach_enforced.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("attach_serving.change_locked", "UPDATE", "loom_router.cells"): 1,
        ("remove.change_locked", "DELETE FROM", "loom_router.hosts"): 1,
        ("remove.change_locked", "DELETE FROM", "loom_router.cells"): 1,
    },
}

# Registration only bootstraps or validates its immutable rerun. Ordinary placement
# writes an immutable org placement/count under its org and cell locks. Reads write
# audit rows only. Trigger setup only enables/installs guards under the migration lock.
EXEMPT_WRITERS = {
    "server/core/cell_triggers.py": {
        ("_create", "CREATE TRIGGER", "{qualified}"): 2,
        ("ensure", "ALTER TABLE", "loom.cell_first"): 1,
        ("_table_statements", "ALTER TABLE", "loom.{_ident(table)}"): 1,
    },
    "server/router/directory.py": {
        ("register", "INSERT INTO", "loom_router.cells"): 1,
        ("register", "INSERT INTO", "loom_router.hosts"): 1,
        ("register", "INSERT INTO", "loom_router.audit"): 1,
        ("place_one", "INSERT INTO", "loom_router.placements"): 1,
        ("place_one", "UPDATE", "loom_router.cells"): 1,
        ("place", "INSERT INTO", "loom_router.audit"): 1,
        ("_audit", "INSERT INTO", "loom_router.audit"): 1,
        # A directory row for each placed org: the org directory, not a cell's control.
        ("register_orgs", "INSERT INTO", "loom_router.org_directory"): 1,
    },
    # The org directory's rows and audit. `reconciled` writes only the generation a cell
    # read its feed under, and only while that is still the cell's mutation generation;
    # `claimed` spends an owner claim of an org placed on the calling cell.
    "server/router/orgs.py": {
        ("_audit", "INSERT INTO", "loom_router.audit"): 1,
        ("create", "INSERT INTO", "loom_router.org_directory"): 1,
        ("create_personal", "INSERT INTO", "loom_router.org_directory"): 1,
        ("create_personal", "INSERT INTO", "loom_router.identity_orgs"): 1,
        ("update", "UPDATE", "loom_router.org_directory"): 4,
        ("claimed", "UPDATE", "loom_router.org_directory"): 1,
        ("delete", "UPDATE", "loom_router.org_directory"): 1,
        ("deleted", "UPDATE", "loom_router.org_directory"): 1,
        ("deleted", "UPDATE", "loom_router.cells"): 1,
        ("deleted", "DELETE FROM", "loom_router.identity_orgs"): 1,
        ("deleted", "DELETE FROM", "loom_router.org_domains"): 1,
        ("reconciled", "UPDATE", "loom_router.cells"): 1,
        ("carry", "INSERT INTO", "loom_router.org_directory"): 1,
        ("carry", "UPDATE", "loom_router.org_directory"): 1,
        ("carry", "UPDATE", "loom_router.cells"): 1,
    },
    # The email-to-org index and the verified mail domains: rows a cell posts for the orgs
    # it holds, never a control.
    "server/router/identity.py": {
        ("add", "INSERT INTO", "loom_router.identity_orgs"): 1,
        ("remove", "DELETE FROM", "loom_router.identity_orgs"): 1,
        ("reconcile_finish", "DELETE FROM", "loom_router.identity_orgs"): 1,
        ("domain_claim", "INSERT INTO", "loom_router.org_domains"): 1,
        ("domain_release", "DELETE FROM", "loom_router.org_domains"): 1,
    },
}

# Unresolved table SQL outside cell controls is classified by exact function and
# target expression, never by a whole-file or execute/f-string exemption. These are
# ClickHouse content/retention/rebuild stores, Keeper locks/marks and provider tables;
# pg_migrate writes only its named migration ledger, and prepare's nonce writes only
# the probe lock table. None is a cell acceptance or directory control write.
GENERIC_SQL_EXCLUSIONS = {
    # The allowlisted feed tables belong to the separate verified record database.
    "server/tracker/store/github_feed.py": {
        ("create_table", "CREATE TABLE IF NOT EXISTS", "{name}"): 1
    },
    "server/cli/cell_prepare.py": {("write_nonces", "INSERT INTO", "{leases.LOCK_TABLE}"): 1},
    "server/code/store/index/prefix_twin.py": {("fill_sql", "INSERT INTO", "{table}"): 1},
    "server/core/ch.py": {("_fenced_statement", "INSERT INTO", "{qualify(table)}"): 1},
    # Session-local external data and the embedded adapter's guarded data insert.
    "server/core/chdb.py": {
        ("AsyncChdbClient._command_with", "INSERT INTO", "{table}"): 1,
        ("AsyncChdbClient._fenced_insert", "INSERT INTO", "{table}"): 1,
    },
    "server/core/leases.py": {
        ("", "INSERT INTO", "{LOCK_TABLE}"): 2,
        ("", "ALTER TABLE", "{LOCK_TABLE}"): 5,
    },
    "server/core/namespace_write_marks.py": {("", "INSERT INTO", "{KEYS_TABLE}"): 1},
    "server/core/schema/migrate_lease.py": {("", "CREATE TABLE IF NOT EXISTS", "{LOCK_TABLE}"): 1},
    "server/core/schema/pg_migrate.py": {
        ("_ledger", "CREATE TABLE IF NOT EXISTS", "{schema}"): 1,
        ("_record_online", "INSERT INTO", "{schema}"): 1,
        ("_apply", "INSERT INTO", "{schema}"): 1,
    },
    # The vector index's ALTER over a fixed list of index tables, and the state rows of
    # an index spec's state table.
    "server/core/schema/vector_index_ddl.py": {
        ("redeclare_statements", "ALTER TABLE", "loom.{table}"): 2
    },
    "server/core/vectors/index/state.py": {
        ("sql", "INSERT INTO", "{t}"): 6,
        ("write_layered_sql", "INSERT INTO", "{t}"): 1,
    },
    # Each namespace's Postgres write stamp, only ever raised.
    "server/core/write_stamps.py": {("", "INSERT INTO", "{TABLE}"): 1},
    # The unconfirmed markers of a clear or a direct write, and the sweep's delete.
    "server/core/unconfirmed.py": {
        ("", "INSERT INTO", "{TABLE}"): 1,
        ("delete", "DELETE FROM", "{TABLE}"): 1,
    },
    "server/memory/store/pg_memory.py": {("_mark_sql", "INSERT INTO", "{unconfirmed.TABLE}"): 1},
    # The secret reseal over its fixed list of sealed Postgres columns.
    "server/cli/secrets.py": {("reseal_postgres", "UPDATE", "{table}"): 1},
    # Each index table, emptied when a re-embedding publishes.
    "server/insights/store/provider_index.py": {("truncate", "TRUNCATE TABLE", "loom.{table}"): 1},
    "server/core/schema/table_rebuild.py": {
        ("copy_sql", "INSERT INTO", "loom.{dst}"): 1,
        ("apply", "DROP TABLE", "loom.{twin}"): 1,
        ("exchange_twin", "DROP TABLE", "loom.{twin}"): 2,
    },
    # On chDB, the old table a boot stopped after its exchange left.
    "server/core/schema/block_columns.py": {("apply", "DROP TABLE", "loom.{twin}"): 1},
    "server/erasure/store/mutations.py": {
        ("run_mutation", "ALTER TABLE", "{table}"): 1,
        ("submit_mutation", "ALTER TABLE", "{table}"): 1,
        ("run_lightweight_delete", "DELETE FROM", "{table}"): 1,
        ("run_keeper_delete", "ALTER TABLE", "{table}"): 1,
    },
    # One bounded batch of a deleted org's rows in one Postgres table (PG_ORG_BATCHES).
    "server/erasure/store/org_scope.py": {("_batch_sql", "DELETE FROM", "{batch.table}"): 2},
    "server/erasure/store/reclaim.py": {("apply_deleted_mask", "ALTER TABLE", "{table}"): 1},
    "server/erasure/store/retention_recalc.py": {
        ("check_or_submit_recalculation", "ALTER TABLE", "{table}"): 1
    },
    "server/erasure/store/retention_restamp.py": {("lightweight_update", "UPDATE", "{table}"): 1},
    "server/erasure/workers/retention_backfill.py": {
        ("backfill_step", "UPDATE", "{set_clause}"): 1
    },
    "server/erasure/workers/retention_restamp.py": {("_submit", "UPDATE", "{set_clause}"): 1},
    "server/knowledge/store/pg_suites.py": {
        ("_insert_sql", "INSERT INTO", "{table}"): 1,
    },
    # The pre-copy's staging tables, its scope's own rows replaced in its transaction, and
    # an erasure's removal from the copy, each over a fixed list of the copy's tables.
    "server/cli/authority_mover.py": {
        ("_staging", "INSERT INTO", "{name}"): 1,
        ("copy_scope", "DELETE FROM", "loom.{table}"): 1,
    },
    "server/core/authority_copy.py": {("_forget", "DELETE FROM", "loom.{table}"): 1},
    # Worker metadata erasure binds the scope and iterates a fixed list of worker metadata
    # tables; the suites step, the Postgres regression-suite tables (`suites.PG_TABLES`).
    "server/erasure/store/steps_pg.py": {
        ("_delete_worker_metadata", "DELETE FROM", "{table}"): 1,
        ("delete_pg_suites_by_namespace", "DELETE FROM", "{table}"): 1,
    },
    # An erasure page's or a decision purge's memories, in a fixed list of memory tables
    # (`FOLLOWERS`).
    "server/memory/domain/pg_followers.py": {
        ("delete_followers_sql", "DELETE FROM", "loom.{t}"): 1,
    },
    # The privacy purges over their fixed lists of tables (`PURGED_TABLES`,
    # `DECISION_PURGE_TABLES`), and the removal records' own table by key.
    "server/knowledge/store/document_purge.py": {("_purge_slice", "DELETE FROM", "{table}"): 2},
    "server/knowledge/store/document_removals.py": {
        ("delete_finished", "DELETE FROM", "{TABLE}"): 1
    },
    "server/memory/store/decision_purge.py": {
        ("delete_rows", "DELETE FROM", "{table}"): 1,
        ("delete_graph", "DELETE FROM", "{table}"): 1,
        ("delete_links", "DELETE FROM", "{table}"): 1,
        ("delete_after_graph", "DELETE FROM", "{table}"): 1,
    },
    # A user erasure's alias map rows: a mention whose canonical name the erasure removes
    # is mapped as itself first (`_KEEP_MEMBERS`, a module constant).
    "server/erasure/store/steps_memory.py": {
        ("", "INSERT INTO", "{_MAP}"): 1,
        ("_scrub_link_cursors", "DELETE FROM", "{_CURSORS}"): 1,
    },
    "server/erasure/store/steps_living_documents.py": {
        ("scrub_anchor_cursors", "DELETE FROM", "{_INDEX_STATE}"): 1,
        # A user erasure's document scrub: an UPDATE of loom.documents' person columns.
        ("scrub_document_people", "UPDATE", "{erased}"): 1,
    },
    "server/erasure/store/steps_principals.py": {
        ("rewrite_live_rows", "INSERT INTO", "{table}"): 1
    },
    # A transfer's stored bundle bytes, a deleted transfer's older versions, and every
    # version of one a boot carried into a job, by its id.
    "server/identity/store/instance_transfers.py": {
        ("drop_parts", "DELETE FROM", "{PARTS}"): 1,
        ("drop_older_versions", "DELETE FROM", "{LEDGER}"): 1,
        ("drop_transfers", "DELETE FROM", "{LEDGER}"): 1,
    },
    "server/insights/domain/analysis.py": {("entity_sql", "INSERT INTO", "{db}"): 1},
    "server/insights/domain/provider_prepared_ddl.py": {
        ("prepared_ddl", "CREATE TABLE", "loom.{prepared}"): 1
    },
    "server/insights/store/provider_cache.py": {
        ("invalidate_staged_cache", "TRUNCATE TABLE", "loom.{names.target}"): 1
    },
    # A provider rebuild's private copies, by journaled UUID after a publish and by the
    # job's id in name and comment when a failed change is discarded.
    "server/insights/store/provider_cleanup.py": {
        ("cleanup_rebuild_copies", "DROP TABLE IF EXISTS", "{db}"): 1,
        ("discard_rebuild_copies", "DROP TABLE IF EXISTS", "{db}"): 1,
    },
    "server/insights/store/provider_participants.py": {("", "ALTER TABLE", "{TABLE}"): 1},
    "server/insights/store/provider_prefix.py": {
        ("derive_staged_prefixes", "TRUNCATE TABLE", "loom.{names.target}"): 1,
        ("derive_staged_prefixes", "INSERT INTO", "loom.{names.target}"): 1,
    },
    "server/insights/store/provider_prepared.py": {
        ("prepare_live_table", "DROP TABLE", "loom.{names.prepared}"): 1,
        ("prepare_live_table", "INSERT INTO", "loom.{names.prepared}"): 1,
        ("prepare_live_table", "ALTER TABLE", "loom.{names.prepared}"): 1,
    },
    "server/insights/store/provider_staging.py": {
        ("create_snapshot", "CREATE TABLE", "loom.{names.snapshot}"): 1,
        ("complete_snapshot", "ALTER TABLE", "loom.{names.snapshot}"): 1,
        ("discard_snapshot", "DROP TABLE", "loom.{names.snapshot}"): 1,
        ("create_snapshot", "INSERT INTO", "loom.{names.snapshot}"): 1,
    },
    "server/insights/store/provider_target.py": {
        ("ensure_target", "CREATE TABLE", "loom.{names.target}"): 1,
        ("_insert_patches", "INSERT INTO", "loom.{names.target}"): 1,
    },
    "server/knowledge/store/blobs.py": {
        ("copy_held", "INSERT INTO", "{TABLE}"): 1,
        ("unwrite", "DELETE FROM", "{TABLE}"): 1,
        ("delete", "DELETE FROM", "{TABLE}"): 1,
        ("delete", "DELETE FROM", "{UPLOADS}"): 1,
        ("forget_uploads", "DELETE FROM", "{UPLOADS}"): 1,
    },
    "server/knowledge/store/chunks.py": {
        ("_record_supersessions", "INSERT INTO", "{SUPERSESSIONS_TABLE}"): 1
    },
    # Account erasure deletes only the connected registry, not cell control rows.
    "server/knowledge/store/connected_accounts.py": {("erase", "DELETE FROM", "{TABLE}"): 1},
    "server/knowledge/store/conversations.py": {
        ("mark_message_saved", "ALTER TABLE", "{table}"): 1,
        ("unsave_message", "DELETE FROM", "{table}"): 1,
        ("unsave_message", "ALTER TABLE", "{table}"): 1,
    },
    "server/knowledge/store/datasets.py": {
        ("forget", "DELETE FROM", "{ROWS}"): 1,
        ("forget", "DELETE FROM", "{DATASETS}"): 1,
        ("forget_published", "DELETE FROM", "{ROWS}"): 1,
        ("forget_published", "DELETE FROM", "{DATASETS}"): 1,
        ("copy_snapshot", "INSERT INTO", "{ROWS}"): 1,
        ("forget_snapshot", "DELETE FROM", "{ROWS}"): 1,
    },
    # The turn maps of revisions no document serves: a retired version's, a failed move's copy.
    "server/knowledge/store/discussion_turns.py": {
        ("delete_revisions", "DELETE FROM", "{TABLE}"): 1
    },
    "server/knowledge/store/document_drafts.py": {("delete", "DELETE FROM", "{TABLE}"): 1},
    "server/knowledge/store/gaps.py": {
        ("delete_miss", "DELETE FROM", "{MISSES}"): 1,
        ("delete_build", "DELETE FROM", "{GAPS}"): 1,
        ("delete_misses", "DELETE FROM", "{MISSES}"): 1,
        ("delete_builds", "DELETE FROM", "{GAPS}"): 1,
    },
    # An owner's deletion binds (org, subject) and iterates the fixed subject-keyed tables.
    "server/knowledge/store/pg_mcp_worker_enrollment.py": {
        ("_delete_subject", "DELETE FROM", "{table}"): 1
    },
    "server/knowledge/store/restore.py": {("unretire", "DELETE FROM", "{SUPERSESSIONS_TABLE}"): 1},
    # The stopped owner and namespace lease scope deletion to knowledge sources; an
    # erased owner's worker rows go the same way, and so do, in a restore, the worker
    # rows bound to accounts that are gone.
    "server/knowledge/store/sources.py": {
        ("erase_connected_owner", "DELETE FROM", "{TABLE}"): 1,
        ("erase_worker_owner", "DELETE FROM", "{TABLE}"): 1,
        ("erase_worker_accounts", "DELETE FROM", "{TABLE}"): 1,
    },
    "server/memory/app/reembed.py": {
        ("in_database_sql", "INSERT INTO", "loom.{table}"): 1,
        ("delete_off_model", "DELETE FROM", "loom.{table}"): 1,
    },
    # The link table, or the event refs table the same sweep and drop are given.
    "server/memory/store/code_links.py": {
        ("_drop_unlinkable", "DELETE FROM", "{table}"): 1,
    },
    # Any plane's RMT table whose old tombstones a sweep or purge leg pages.
    "server/core/tombstone_purge.py": {("purge_tombstones", "DELETE FROM", "{table}"): 1},
    # A row-link table's links, written again with their row's sort key.
    "server/memory/store/graph_relink.py": {("_key_links_sql", "INSERT INTO", "{tables.rowed}"): 1},
    # The memory journal's hourly partitions, each named from its hour: the next one made,
    # one past the horizon dropped.
    "server/memory/store/pg_journal.py": {
        ("add_partition", "CREATE TABLE", "loom.{name}"): 1,
        ("_drop", "DROP TABLE", "loom.{name}"): 1,
    },
    # A reconcile's ClickHouse scratch table, and its bulk republication from it into the
    # memory tables.
    "server/memory/store/restore_backlog.py": {
        ("_fill.insert", "INSERT INTO", "{TABLE}"): 1,
        ("_insert", "INSERT INTO", "loom.{table}"): 1,
        ("create", "CREATE TABLE", "{TABLE}"): 1,
        ("drop", "DROP TABLE IF EXISTS", "{TABLE}"): 1,
        ("republish", "TRUNCATE TABLE", "{TABLE}"): 1,
    },
    "server/memory/store/graph_projections.py": {("KeeperLayout", "INSERT INTO", "{TABLE}"): 1},
    "server/memory/store/lifecycle.py": {("_tombstone_where", "ALTER TABLE", "{table}"): 1},
    "server/memory/store/redaction.py": {("delete_by_key", "ALTER TABLE", "{table}"): 1},
    "server/memory/store/term_freq.py": {("_delete", "ALTER TABLE", "{table}"): 1},
    "server/memory/store/webhooks.py": {("mark_dead", "INSERT INTO", "{ATTEMPTS}"): 1},
    "server/storage/retention_overrides.py": {
        ("compute_alters", "ALTER TABLE", "{target.table}"): 1,
        ("installed_ttl", "ALTER TABLE", "{table}"): 1,
        ("apply", "ALTER TABLE", "{target.table}"): 1,
    },
}

# Schema creation/extension and immutable-trigger installation run as migrations,
# never as live acceptance writers. Restore acceptance sinks are classified above
# and enter only after a fresh claim on the retained ATTACH session.
MIGRATION_WRITERS = {
    "schemas/pg_migrations/008_cells.sql": {
        ("CREATE TABLE IF NOT EXISTS", "loom.cell_first"): 1,
        ("DROP TRIGGER", "loom.cell_first"): 2,
        ("CREATE TRIGGER", "loom.cell_first"): 2,
        ("ALTER TABLE", "loom.cell_first"): 2,
        ("CREATE TABLE IF NOT EXISTS", "loom.tenancy_mode"): 1,
        ("CREATE TABLE IF NOT EXISTS", "loom.cell_self"): 1,
    },
    "schemas/router_migrations/001_directory.sql": {
        ("CREATE TABLE IF NOT EXISTS", "loom_router.cells"): 1,
        ("CREATE TABLE IF NOT EXISTS", "loom_router.placements"): 1,
        ("DROP TRIGGER", "loom_router.placements"): 2,
        ("CREATE TRIGGER", "loom_router.placements"): 2,
        ("CREATE TABLE IF NOT EXISTS", "loom_router.hosts"): 1,
        ("CREATE TABLE IF NOT EXISTS", "loom_router.audit"): 1,
    },
    "schemas/router_migrations/002_cell_upstream.sql": {("ALTER TABLE", "loom_router.cells"): 1},
    "schemas/router_migrations/003_cell_next_credential.sql": {
        ("ALTER TABLE", "loom_router.cells"): 1
    },
    "schemas/router_migrations/005_control_generation.sql": {
        ("ALTER TABLE", "loom_router.cells"): 1
    },
    # The org directory and its feed; the feed's seed and its trigger function's upsert.
    "schemas/router_migrations/006_org_directory.sql": {
        ("CREATE TABLE IF NOT EXISTS", "loom_router.org_directory"): 1,
        ("CREATE TABLE IF NOT EXISTS", "loom_router.org_feed"): 1,
        ("INSERT INTO", "loom_router.org_feed"): 2,
        ("DROP TRIGGER", "loom_router.placements"): 1,
        ("DROP TRIGGER", "loom_router.org_directory"): 1,
        ("ALTER TABLE", "loom_router.cells"): 1,
    },
    # The owner claim's columns.
    "schemas/router_migrations/007_org_owner_claim.sql": {
        ("ALTER TABLE", "loom_router.org_directory"): 4,
    },
    # When an org was suspended.
    "schemas/router_migrations/008_org_suspension.sql": {
        ("ALTER TABLE", "loom_router.org_directory"): 1,
    },
    "schemas/router_migrations/009_org_deletion.sql": {
        ("ALTER TABLE", "loom_router.org_directory"): 2,
    },
    # The email-to-org index.
    "schemas/router_migrations/010_identity_orgs.sql": {
        ("CREATE TABLE IF NOT EXISTS", "loom_router.identity_orgs"): 1,
    },
    # The mail domains orgs verified.
    "schemas/router_migrations/011_org_domains.sql": {
        ("CREATE TABLE IF NOT EXISTS", "loom_router.org_domains"): 1,
    },
}


def calls(node: ast.AST) -> set[str]:
    return {ast.unparse(child) for child in ast.walk(node) if isinstance(child, ast.Call)}


def function(path: str, name: str) -> ast.AST:
    return inventory((ROOT / path).read_text()).functions[name]


@pytest.mark.parametrize(
    ("path", "name", "required"),
    [
        (
            "server/cli/cell_restore.py",
            "Restore.control",
            [
                "cell_control.check_lock(self.conn)",
                "cell_control.paired(self.conn, row)",
                "cell_control.claim(self.conn, self.operator, row)",
                "cell_control.preconditions(self.claimed)",
            ],
        ),
        (
            "server/cli/cell_restore.py",
            "Restore.run",
            [
                "self.control(first['descriptor'], claim=True)",
                "_migrate(self.conn, self.budget.left())",
                "cell_control.check_lock(self.conn)",
                "stores.nonces(ch, self.conn)",
            ],
        ),
        (
            "server/cli/cell_restore.py",
            "Restore.finish",
            [
                "self.control(descriptor)",
                "self.control(first['descriptor'])",
                "local.state(self.conn, descriptor, self.recorded)",
                "repair(self.conn, descriptor)",
            ],
        ),
        (
            "server/cli/cell_restore.py",
            "Restore.copy",
            ["local.tenancy(self.conn, descriptor, self.recorded, answer['orgs'])"],
        ),
        (
            "server/cli/cell_restore.py",
            "_migrate",
            ["pg_migrate.migrate_borrowed(conn)"],
        ),
        *[
            (
                "server/cli/cell_restore_pg.py",
                name,
                ["checked(conn, descriptor, recorded)", "transaction(conn, write)"],
            )
            for name in ("tenancy", "state")
        ],
        (
            "server/cli/cell_restore_triggers.py",
            "repair",
            ["apg.lock_held(conn)", "_tables(conn, descriptor)"],
        ),
        (
            "server/cli/cell_update_run.py",
            "update",
            ['cell_control.run("update", run.start)'],
        ),
        (
            "server/cli/cell_update_run.py",
            "Run.start",
            [
                "cell_control.claim(owner.conn, self.call, self.row)",
                "local.paired(self.state, self.row)",
            ],
        ),
        (
            "server/cli/cell_update_pg.py",
            "write",
            ["owner.transaction(change)"],
        ),
        (
            "server/cli/cell_update_pg.py",
            "write.change",
            ["cell_control.paired(conn, registered)", "read(conn, expected.cell)"],
        ),
        (
            "server/router/directory.py",
            "update_addresses",
            ["_attach_change(cell_name, expected, change)"],
        ),
        (
            "server/router/directory.py",
            "configuration_placements",
            ["_attach_change(cell_name, expected, read)"],
        ),
        (
            "server/cli/cell_automation.py",
            "command",
            ['cell_control.run("automation", lambda owner: provision(owner, router, args))'],
        ),
        (
            "server/cli/cell_automation.py",
            "provision",
            [
                "cell_control.claim(owner.conn, call, row)",
                'cell_control.mutate(owner.conn, call, row, "/administration", {"bots": bots})',
            ],
        ),
        (
            "server/cli/cell_prepare.py",
            "prepare",
            [
                'cell_control.run("prepare", lambda owner: _prepare_locked(ch, args, router, transport, owner))'
            ],
        ),
        (
            "server/cli/cell_prepare.py",
            "_prepare_locked",
            [
                "cell_control.claim(conn, call, snapshot)",
                "owner.call(lambda: _write_rows(conn, rows, answer, current, nxt), total_s=cell_control.TRANSACTION_S)",
            ],
        ),
        (
            "server/cli/cell_prepare.py",
            "_write_rows",
            ["cell_control.transaction(conn, write)", "_read_rows(conn, count_tenancy=False)"],
        ),
        ("server/cli/cell_attach.py", "Run.run", ['cell_control.run("attach", self._owned)']),
        (
            "server/cli/cell_attach_pg.py",
            "_mode_try",
            [
                "owner.call(lambda: _mode_transaction(owner.conn, lock_ms, mark, expected_cell, expected_fp), total_s=bound_s)"
            ],
        ),
        (
            "server/cli/cell_control.py",
            "Owner.transaction",
            ["self.call(lambda: transaction(self.conn, work), total_s=TRANSACTION_S)"],
        ),
        (
            "server/cli/cell_attach.py",
            "Run._owned",
            ["cell_control.claim(self.lock_conn, self.router.call, self.row)"],
        ),
        (
            "server/cli/cell_attach.py",
            "Run.commit_mode",
            [
                "apg.commit_enforced(self.owner, self.confirm_lock, self.ready_for_commit, self.wait, self.log, mark, expected_cell=self.name, expected_fp=self.own_fp)"
            ],
        ),
        (
            "server/cli/cell_attach_pg.py",
            "_mode_transaction",
            ["cell_control.check_lock(conn)", "conn.transaction()", "tx.commit()"],
        ),
        (
            "server/cli/cell_control.py",
            "transaction",
            ["check_lock(conn)", "tx.commit()"],
        ),
        (
            "server/cli/cell_control.py",
            "claim",
            ["check_lock(conn)", "paired(conn, row)"],
        ),
        (
            "server/cli/cell_control.py",
            "backout",
            [
                "claim(conn, call, row)",
                'mutate(conn, call, row, "/limit", {"closed": True})',
                "owner.transaction(clear_state)",
                "owner.transaction(clear_triggers)",
                "paired(conn, row)",
            ],
        ),
        (
            "server/cli/cell.py",
            "_remove_locked",
            [
                'cell_control.run("remove", remove)',
                "cell_control.claim(conn, call, row)",
                "cell_control.check_lock(conn)",
            ],
        ),
        (
            "server/router/directory.py",
            "_control_transaction",
            [
                "_ControlOwner(seconds)",
                "owner.start(lambda: owner.work(change))",
                "owner.wait(task, owner.work_end)",
                "owner.finish(task)",
            ],
        ),
        (
            "server/router/directory.py",
            "_ControlOwner.work",
            [
                "self.context.__aenter__()",
                "self.conn.transaction()",
                "tx.start()",
                "change(self.conn)",
                "tx.commit()",
            ],
        ),
        (
            "server/router/directory.py",
            "_attach_change",
            [
                "_control_transaction(locked, seconds=CONTROL_MAX_S)",
                "control_refusal(attaching, expected, claim=claim)",
                "change(conn, attaching)",
            ],
        ),
        (
            "server/router/directory.py",
            "_operator_change",
            ["_attach_change(cell_name, expected, change_locked)", "change(conn, found.row)"],
        ),
        (
            "server/router/directory.py",
            "set_limit",
            ['_operator_change(cell_name, "limit", change, expected)'],
        ),
        (
            "server/router/directory.py",
            "rotate_credential",
            ['_operator_change(cell_name, "credential", change, expected)'],
        ),
        (
            "server/router/directory.py",
            "claim",
            ["_attach_change(cell_name, expected, change_locked, claim=True)"],
        ),
        (
            "server/router/directory.py",
            "update_configuration",
            [
                "_control_transaction(locked, seconds=CONTROL_MAX_S)",
                "control_refusal(found, expected)",
                "_configuration_commit(conn, found, current, pending, new, action, "
                "registered=named)",
            ],
        ),
        (
            "server/router/directory.py",
            "attach_place",
            ["_attach_change(cell_name, expected, change_locked, names=batch)"],
        ),
        *[
            (
                "server/router/directory.py",
                name,
                ["_attach_change(cell_name, expected, change_locked)"],
            )
            for name in (
                "set_administration",
                "attach_begin",
                "attach_enforced",
                "attach_serving",
                "remove",
            )
        ],
    ],
)
def test_guarded_entrypoints_keep_shared_boundaries(path, name, required):
    actual = calls(function(path, name))
    for expression in required:
        assert ast.unparse(ast.parse(expression, mode="eval").body) in actual, (
            path,
            name,
            expression,
        )


def test_dynamic_cleanup_scope_cannot_expand_unclassified():
    backout = function("server/cli/cell_control.py", "backout")
    cleanup_tables = [
        ast.literal_eval(node.iter)
        for node in ast.walk(backout)
        if isinstance(node, ast.For)
        and ast.unparse(node.target) == "table"
        and isinstance(node.iter, ast.Tuple)
    ]
    assert cleanup_tables == [("cell_first", "tenancy_mode", "cell_self", "tenancy")]
    assert "t.tgname IN ('tenancy_insert', 'tenancy_update', 'tenancy_record')" in ast.unparse(
        backout
    )


def test_reads_registration_and_immutable_placement_are_explicit_exceptions():
    path = "server/router/directory.py"
    found = inventory((ROOT / path).read_text())
    for name in (
        "routing",
        "credentials",
        "first_cell",
        "first_cell_named",
        "lookup",
        "attach_read",
    ):
        assert name in found.functions
        assert not any(owner == name for owner, _verb, _target in found.writes)
    # Operator reads may audit, but cannot bypass control guards for a state write.
    assert any(call.startswith("_audit(") for call in calls(found.functions["attach_read"]))
    assert "_rerun_refusal(held, reg)" in calls(found.functions["register"])
    assert "place_one(conn, org, cell_name, candidate, refusal)" in calls(found.functions["place"])
    assert "cell_of(locked)" in calls(found.functions["place"])
    assert "verify(candidate)" in calls(found.functions["place"])
    assert "placement_reason(candidate, refusal)" in calls(found.functions["place_one"])
    assert "refusal(candidate)" in calls(found.functions["placement_reason"])
    for name in ("set_limit", "rotate_credential"):
        assert not any(call.startswith("claim(") for call in calls(found.functions[name]))


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        ('"UPDATE loom.cell_self SET current_fp = $1"', ("UPDATE", "loom.cell_self")),
        (
            '"WITH expected AS (SELECT 1) UPDATE loom.cell_self SET current_fp = $1"',
            ("UPDATE", "loom.cell_self"),
        ),
        (
            '"WITH expected AS (SELECT 1) DELETE FROM loom_router.cells WHERE cell = $1"',
            ("DELETE FROM", "loom_router.cells"),
        ),
        (
            '"WITH changed AS (UPDATE loom.cell_self SET current_fp = $1 RETURNING 1) SELECT * FROM changed"',
            ("UPDATE", "loom.cell_self"),
        ),
        (
            '"WITH outer_cte AS (WITH inner_cte AS (SELECT 1) UPDATE loom_router.cells SET closed = true RETURNING cell) SELECT * FROM outer_cte"',
            ("UPDATE", "loom_router.cells"),
        ),
        (
            '"INSERT INTO loom_router.cells (cell) VALUES ($1)"',
            ("INSERT INTO", "loom_router.cells"),
        ),
        ('f"DELETE FROM loom.{table}"', ("DELETE FROM", "loom.{table}")),
        ('f"UPDATE {target} SET current_fp = $1"', ("UPDATE", "{target}")),
        ('"DROP TABLE IF EXISTS loom.cell_self"', ("DROP TABLE IF EXISTS", "loom.cell_self")),
        ('f\'DROP TRIGGER "{name}" ON loom."{table}"\'', ("DROP TRIGGER", "loom.{table}")),
    ],
)
def test_inventory_detects_new_literal_and_dynamic_writers(statement, expected):
    source = (
        f"async def unclassified(conn, table, target, name):\n    await conn.execute({statement})\n"
    )
    found = inventory(source).writes
    assert found == Counter({("unclassified", *expected): 1})
    assert not any(
        "unclassified" == owner
        for group in (GUARDED_WRITERS, EXEMPT_WRITERS, GENERIC_SQL_EXCLUSIONS)
        for entries in group.values()
        for owner, _verb, _target in entries
    )


def test_acceptance_writer_callsites_are_classified():
    # Another caller of a checked writer still needs its own claim and ownership proof.
    names = {"_write_rows", "_mode_try", "_mode_transaction", "commit_enforced", "backout"}
    actual = Counter()
    for path in (ROOT / "server").rglob("*.py"):
        found = inventory(path.read_text())
        for owner, node in found.functions.items():
            # These owners have no nested functions; walk only the direct callsites.
            for child in ast.walk(node):
                if isinstance(child, ast.Call):
                    target = ast.unparse(child.func)
                    if target.rsplit(".", 1)[-1] in names:
                        actual[(str(path.relative_to(ROOT)), owner, target)] += 1
    assert actual == Counter(
        {
            ("server/cli/cell_prepare.py", "_prepare_locked", "_write_rows"): 1,
            ("server/cli/cell_attach_pg.py", "commit_enforced", "_mode_try"): 1,
            ("server/cli/cell_attach_pg.py", "_mode_try", "_mode_transaction"): 1,
            ("server/cli/cell_attach.py", "Run.commit_mode", "apg.commit_enforced"): 1,
        }
    )


def test_restore_claim_precedes_schema_probes_and_acceptance():
    run = function("server/cli/cell_restore.py", "Restore.run")
    found = {ast.unparse(node.func): node for node in ast.walk(run) if isinstance(node, ast.Call)}
    claim = found["self.control"]
    gate = found["self.check_stores"]
    assert (
        found["self.open"].lineno
        < gate.lineno
        < found["apg.direct_refusals"].lineno
        < found["apg.encoding_refusals"].lineno
        < found["apg.take_lock"].lineno
        < claim.lineno
    )
    policy = function("server/cli/cell_restore.py", "Restore.check_stores")
    declarations = [
        node
        for node in ast.walk(policy)
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "check_org_free"
    ]
    assert len(declarations) == 1
    declaration = declarations[0].args[0]
    assert isinstance(declaration, ast.Call) and ast.unparse(declaration.func) == "writes"
    assert ast.literal_eval(declaration.args[0]) == "restores this cell's metadata"
    assert any(kw.arg == "state_reader" for kw in declarations[0].keywords)
    assert any(kw.arg == "claim" and ast.literal_eval(kw.value) is True for kw in claim.keywords)
    assert (
        claim.lineno
        < found["_migrate"].lineno
        < found["stores.nonces"].lineno
        < found["self.finish"].lineno
    )


def test_cte_data_modification_classifies_every_literal_sink():
    source = """
async def unclassified(conn):
    await conn.execute("WITH changed AS (DELETE FROM loom.cell_self RETURNING 1) "
                       "/* body done */ UPDATE loom_router.cells SET closed = true")
"""
    assert inventory(source).writes == Counter(
        {
            ("unclassified", "DELETE FROM", "loom.cell_self"): 1,
            ("unclassified", "UPDATE", "loom_router.cells"): 1,
        }
    )


def test_restore_page_reuses_bounded_directory_owner_without_global_lock():
    (owner,) = [
        node
        for node in ast.walk(function("server/router/directory.py", "restore_read"))
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "_control_transaction"
    ]
    (work,) = owner.args
    assert isinstance(work, ast.Lambda) and isinstance(work.body, ast.Call)
    assert ast.unparse(work.body.func) == "_restore_page"
    assert [(kw.arg, ast.unparse(kw.value)) for kw in owner.keywords] == [
        ("seconds", "RESTORE_READ_MAX_S")
    ]
    page = calls(function("server/router/directory.py", "_restore_page"))
    assert not any(
        "advisory" in call or "transaction(" in call or "__aenter__" in call for call in page
    )
