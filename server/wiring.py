"""The composition root's wiring: each platform seam gets the domain piece
that fills it.

Platform packages never import a domain (tests/unit/test_package_contracts.py);
where one needs a domain's answer it declares a seam and this module hands
the answer in: the namespace directory the auth gate and the ledger read,
the domain facts the state gauges read, the observer the ClickHouse client
calls after each insert (the memory plane's recent writes and the entity
graph's write marks), the retention stamps it puts on each row of a table under
namespace retention, the writer a Postgres commit's audit row names and a namespace's
review rule judges, and the reader of the required regression suites a memory commit
asks.
Every process entry point calls `wire()` once before it serves: server/main.py
at import, the worker and the CLI before they run, the test suites from their
conftest.
"""

from __future__ import annotations


def wire() -> None:
    from server.auth.directory import use_directory
    from server.code.app.index import tier_health
    from server.code.app.index import tier_lags as tier_lag_rows
    from server.code.domain.index import repos, tier_lags
    from server.core.ch import add_insert_observer
    from server.core.datetimes import utc_now
    from server.core.retention_stamps import set_row_stamper
    from server.erasure.store.consent import ConsentPolicy, use_policy
    from server.identity.app import retention_stamp
    from server.identity.app.directory import IdentityDirectory
    from server.knowledge.app import anchor_lag
    from server.knowledge.domain.live_chunks import live_chunk_sql
    from server.memory.app import (
        blacklist_guard,
        code_link_lag,
        graph_settle,
        graph_write_marks,
        provenance,
        suite_holds,
    )
    from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES
    from server.memory.store import (
        blacklist_policy,
        key_slices,
        pg_publish,
        refusals,
        review_gate,
        suite_gate,
    )
    from server.observability.budget_notifications import use_observer
    from server.observability.state_inputs import StateInputs, use_state_inputs
    from server.settings import settings
    from server.tasks.app.budget_notifications import schedule

    add_insert_observer(graph_write_marks.observe_insert)
    add_insert_observer(graph_settle.observe_insert)
    set_row_stamper(retention_stamp.stamp_rows)
    use_directory(IdentityDirectory())
    use_observer(schedule)
    pg_publish.use_writer(provenance.writer_actor)
    refusals.use_writer(provenance.writer_actor)
    review_gate.use_writer(provenance.writer_actor)
    suite_gate.use_reader(
        lambda org, namespace, pairs, ch: suite_holds.read_required(org, namespace, pairs, ch=ch)
    )
    blacklist_policy.use_policy(
        blacklist_policy.BlacklistPolicy(
            capture=lambda org: blacklist_guard.capture_policy(org),
            enforce=lambda *args, **kwargs: blacklist_guard.enforce_rows(*args, **kwargs),
            matches=lambda **kwargs: blacklist_guard.find_match(**kwargs),
        )
    )
    use_policy(
        ConsentPolicy(
            fence=lambda org, kind, value: refusals.erasure_fence(org, kind, value),
            lease_client=lambda ch: refusals._lease_client(ch),
            lock_erasure=lambda *args, **kwargs: refusals.lock_erasure(*args, **kwargs),
            lock_namespaces=lambda *args, **kwargs: refusals.lock_namespaces(*args, **kwargs),
            record_clickhouse=lambda *args, **kwargs: refusals.record_clickhouse(*args, **kwargs),
            record_postgres=lambda *args, **kwargs: refusals.record_postgres(*args, **kwargs),
            insert_clickhouse=lambda *args, **kwargs: refusals.insert_clickhouse(*args, **kwargs),
            insert_postgres=lambda *args, **kwargs: refusals.insert_postgres(*args, **kwargs),
            held_text_rows=lambda rows: refusals.held_text_rows(rows),
        )
    )
    use_state_inputs(
        StateInputs(
            live_chunk_sql=lambda names: live_chunk_sql(namespace_set=names),
            unembedded_memory_types=tuple(sorted(NON_SEARCHABLE_TYPES)),
            memory_key_slices=key_slices,
            # read through the module at every probe: the registry snapshot moves. An
            # entry another Loom instance indexes runs no tier here and is left out
            code_repos=lambda: repos.local_repos(),
            repos_config_errors=lambda: repos.config_error_count(),
            code_lag_state_keys=(
                *tier_lags.WATERMARK_KEYS,
                tier_lags.KEY,
                tier_lags.CLONE_HEAD_KEY,
            ),
            code_tier_lag_counts=lambda states: tier_lags.lag_counts(
                states,
                tiers=tier_lag_rows.lag_tiers(),
                now=utc_now(),
                max_age_s=tier_lag_rows.max_age_s(),
                stale_after=settings.code_stale_after_commits,
            ),
            code_tier_counts=lambda: tier_health.fleet_counts(),
            code_link_counts=lambda: (code_link_lag.behind(), code_link_lag.followed()),
            doc_anchor_counts=lambda: (
                anchor_lag.behind(),
                anchor_lag.failing(),
                anchor_lag.mark_lag_p95(),
            ),
        )
    )
