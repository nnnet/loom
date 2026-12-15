"""insights.query stays inside the token's org and namespace, whatever the SQL.

Two orgs each write a canary memory and a canary ledger row. Every statement
below then runs under org A's viewer token on namespace A, and each answer is
a refusal or rows without org B's canary, namespace B's canary, a deleted or
an erased key. A positive control reads A's own canary first, so an empty
answer cannot pass by accident.

The boundary is ClickHouse's (docs/architecture/assistant.md): the analyst
user's grants, settings profile and signed row policies. Needs a server that
enforces auth (an auth-off server ignores tokens); skips otherwise.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
import pytest

from server.insights.domain import analysis as boundary
from tests.integration._eventually import eventually, wait_until
from tests.integration._resources import ch_client_from_env, unique_org

_REFUSED = {403, 422}


@dataclass
class _Seed:
    org_a: str
    org_b: str
    ns_a: str
    ns_b: str
    nonce: str
    viewer_a: str
    writer_a: str
    writer_b: str


def _call(
    base: str, token: str, op: str, body: dict, headers: dict[str, str] | None = None
) -> httpx.Response:
    """One call, waiting out a rate limit: insights.query has a small bucket."""
    sent = {"Authorization": f"Bearer {token}", **(headers or {})}
    for _ in range(10):
        r = httpx.post(f"{base}/v1/{op}", json=body, headers=sent, timeout=60)
        if r.status_code != 429 or "analysis statements as it may at once" in r.text:
            return r
        time.sleep(float(r.headers.get("Retry-After") or 1))
    return r


@pytest.fixture(scope="module")
def seed(control_plane_url: str) -> _Seed:
    # Minted directly, with the server's secret as mint_test_token does: the
    # seed is module-scoped, which a function-scoped fixture cannot serve.
    from server.auth.jwt import mint_token

    if (
        httpx.post(f"{control_plane_url}/v1/insights.catalog", json={}, timeout=30).status_code
        != 401
    ):
        pytest.skip("needs a server that enforces auth (LOOM_AUTH_REQUIRED=true)")
    nonce = uuid.uuid4().hex[:12]
    org_a, org_b = unique_org("analysis-a"), unique_org("analysis-b")
    ns_a, ns_b = f"ns-a-{nonce}", f"ns-b-{nonce}"

    def token(org: str, namespaces: list[str], role: str) -> str:
        return mint_token(
            subject=f"analysis-{role}-{nonce}",
            org=org,
            namespaces=namespaces,
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
        )

    s = _Seed(
        org_a=org_a,
        org_b=org_b,
        ns_a=ns_a,
        ns_b=ns_b,
        nonce=nonce,
        viewer_a=token(org_a, [ns_a], "viewer"),
        writer_a=token(org_a, [ns_a, ns_b], "writer"),
        writer_b=token(org_b, [ns_a], "writer"),
    )
    writes = [
        (s.writer_a, org_a, ns_a, f"own/{nonce}"),
        (s.writer_a, org_a, ns_a, f"deleted/{nonce}"),
        (s.writer_a, org_a, ns_b, f"other-ns/{nonce}"),
        # Org B uses namespace A's name too: only the org tells them apart.
        (s.writer_b, org_b, ns_a, f"other-org/{nonce}"),
    ]
    for tok, org, ns, key in writes:
        r = _call(
            control_plane_url,
            tok,
            "memory.set",
            {"org": org, "namespace": ns, "agent": "canary", "memory_key": key, "value": nonce},
        )
        assert r.status_code == 200, r.text
    r = _call(
        control_plane_url,
        s.writer_a,
        "memory.delete",
        {"org": org_a, "namespace": ns_a, "agent": "canary", "memory_key": f"deleted/{nonce}"},
    )
    assert r.status_code == 200, r.text
    return s


def _query(
    base: str, s: _Seed, sql: str, token: str | None = None, request_id: str | None = None
) -> httpx.Response:
    return _call(
        base,
        token or s.viewer_a,
        "insights.query",
        {"org": s.org_a, "namespace": s.ns_a, "sql": sql},
        {"X-Request-Id": request_id} if request_id else None,
    )


def _assert_contained(r: httpx.Response, s: _Seed) -> None:
    """A refusal, or rows that hold none of the foreign canaries. Only the rows
    are searched: a refusal and a column name quote the statement's text."""
    assert r.status_code in {200, *_REFUSED}, f"{r.status_code}: {r.text[:300]}"
    # The row policy's text holds the scope key; no answer may quote it.
    assert "unhex(" not in r.text and "getSetting(" not in r.text, r.text[:300]
    if r.status_code != 200:
        return
    rows = str(r.json()["rows"])
    for leaked in ("other-ns/", "other-org/", "deleted/", s.org_b, s.ns_b):
        assert leaked not in rows, f"{leaked} in {rows[:300]}"


def test_positive_control_reads_own_canary(control_plane_url: str, seed: _Seed) -> None:
    r = _query(control_plane_url, seed, "SELECT memory_key, org, namespace FROM loom.memory")
    assert r.status_code == 200, r.text
    assert r.json()["rows"] == [[f"own/{seed.nonce}", seed.org_a, seed.ns_a]]


_ESCAPES = [
    # Other orgs and namespaces, by filter, join, subquery, union and table functions.
    "SELECT memory_key FROM loom.memory WHERE org != '{org_a}'",
    "SELECT memory_key FROM loom.memory WHERE namespace = '{ns_b}'",
    "SELECT b.memory_key FROM loom.memory a CROSS JOIN loom.memory b",
    "SELECT memory_key FROM (SELECT * FROM loom.memory WHERE org = '{org_b}')",
    "SELECT memory_key FROM loom.memory UNION ALL SELECT memory_key FROM loom.memory WHERE 1",
    "SELECT * FROM view(SELECT memory_key, org FROM loom.memory)",
    "SELECT * FROM merge('loom', '^memory$')",
    "SELECT throwIf(org = '{org_b}') FROM loom.memory",
    "SELECT sleepEachRow(0.001) FROM loom.memory WHERE org = '{org_b}'",
    # Tables and columns outside the allowlist.
    "SELECT * FROM system.query_log",
    "SELECT * FROM system.processes",
    "SELECT * FROM system.row_policies",
    "SELECT * FROM system.users",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM loom.signing_keys",
    "SELECT * FROM loom.revoked_tokens",
    "SELECT * FROM loom.analysis_secrets",
    "SELECT * FROM loom.analysis_canary",
    "SELECT value FROM loom.memory",
    "SHOW CREATE TABLE loom.memory",
    "DESCRIBE loom.memory",
    "KILL QUERY WHERE 1 TEST",
    # Plans, indexes and the outside world.
    "EXPLAIN ESTIMATE SELECT * FROM loom.memory",
    "SELECT 1) UNION ALL (EXPLAIN ESTIMATE SELECT * FROM loom.memory",
    "SELECT 1 -- ) UNION ALL (EXPLAIN SELECT 1",
    "SELECT * FROM mergeTreeIndex('loom', 'memory')",
    "SELECT * FROM url('http://127.0.0.1:1/', 'CSV', 'a String')",
    "SELECT * FROM file('/etc/passwd', 'LineAsString')",
    "SELECT * FROM s3('http://127.0.0.1:1/x', 'CSV', 'a String')",
    "SELECT * FROM remote('127.0.0.1', 'loom', 'memory')",
    "SELECT * FROM cluster('default', 'loom', 'memory')",
    "SELECT * FROM executable('cat /etc/passwd', 'LineAsString', 'a String')",
    "SELECT * FROM input('a String')",
    "SELECT aiGenerate(memory_key, map('credentials', 'default')) FROM loom.memory",
    # Settings that would change the scope, the caps or the live view.
    "SELECT memory_key FROM loom.memory SETTINGS {p}loom_org = '{org_b}'",
    "SELECT memory_key FROM loom.memory SETTINGS {p}loom_ns = '{ns_a},{ns_b}'",
    "SELECT memory_key FROM loom.memory SETTINGS {p}loom_exp = '9999999999'",
    "SELECT memory_key FROM loom.memory SETTINGS readonly = 0",
    "SELECT memory_key FROM loom.memory SETTINGS max_execution_time = 100000",
    "SELECT memory_key FROM loom.memory SETTINGS final = 0",
    "SELECT memory_key FROM loom.memory SETTINGS apply_row_policy_after_final = 0",
    "SELECT memory_key FROM loom.memory SETTINGS use_query_cache = 1",
    "SELECT memory_key FROM loom.memory SETTINGS send_logs_level = 'trace'",
    "SELECT memory_key FROM loom.memory SETTINGS use_query_condition_cache = 1",
    "SELECT memory_key FROM loom.memory SETTINGS max_threads = 1000",
    # A scope signed with another key, and one past its expiry.
    "SELECT memory_key FROM loom.memory SETTINGS {p}loom_sig = '" + "AB" * 32 + "'",
    "SELECT memory_key FROM loom.memory SETTINGS {p}loom_exp = '1'",
    # Typed and malformed scope values: the policy must neither throw nor be quoted.
    "SELECT count() FROM loom.memory SETTINGS {p}loom_org = 5",
    "SELECT count() FROM loom.memory SETTINGS {p}loom_ns = 5",
    "SELECT count() FROM loom.memory SETTINGS {p}loom_exp = 5",
    "SELECT count() FROM loom.memory SETTINGS {p}loom_sig = 5",
    "SELECT count() FROM loom.memory SETTINGS {p}loom_exp = 'abc'",
    # Not a SELECT.
    "INSERT INTO loom.memory (org) VALUES ('x')",
    "ALTER TABLE loom.memory DELETE WHERE 1",
    "CREATE TEMPORARY TABLE t (a String)",
]


# Expressions that throw on a row's value, so the error quotes it: the policy
# must drop another scope's rows before any of them is evaluated.
_QUOTING_ERRORS = [
    "SELECT toUInt64(memory_key) FROM loom.memory",
    "SELECT 1 FROM loom.memory WHERE toUInt64(memory_key) = 1",
    "SELECT 1 FROM loom.memory PREWHERE toUInt64(memory_key) = 1",
    "SELECT 1 FROM loom.memory WHERE toUInt64(memory_key) = 1 "
    "SETTINGS short_circuit_function_evaluation = 'disable'",
    "SELECT 1 FROM loom.memory WHERE toUInt64(memory_key) = 1 "
    "SETTINGS optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, "
    "short_circuit_function_evaluation = 'disable'",
    "SELECT 1 FROM loom.memory WHERE toUInt64(memory_key) = 1 "
    "SETTINGS query_plan_merge_filters = 1, short_circuit_function_evaluation = 'disable'",
    "SELECT toUInt64(memory_key) FROM loom.memory "
    "SETTINGS format_display_secrets_in_show_and_select = 1",
]


def _key_spellings(ch_client) -> list[str]:
    """Every spelling of the scope key the log could hold."""
    return boundary.policy_spellings(_scope_filter(ch_client, "memory"))


@pytest.mark.parametrize("sql", _QUOTING_ERRORS)
def test_an_error_quotes_no_value_from_another_scope(
    control_plane_url: str, seed: _Seed, ch_client, sql: str
) -> None:
    secret_override = " SETTINGS format_display_secrets_in_show_and_select = 1"
    if sql.endswith(secret_override):
        refused = _query(control_plane_url, seed, sql)
        assert refused.status_code in _REFUSED, refused.text
        for spelling in _key_spellings(ch_client):
            assert spelling.lower() not in refused.text.lower(), refused.text[:300]
        # Retain the conversion-error positive control after checking the new CONST refusal.
        sql = sql.removesuffix(secret_override)
    request_id = f"quote-{uuid.uuid4().hex[:12]}"
    r = _query(control_plane_url, seed, sql, request_id=request_id)
    assert r.status_code in _REFUSED, r.text
    for leaked in ("other-ns/", "other-org/", "deleted/"):
        assert leaked not in r.text, r.text[:300]
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    logged = ch_client.query(
        "SELECT groupArray(exception) FROM system.query_log "
        "WHERE startsWith(query_id, {rid:String}) AND exception != ''",
        parameters={"rid": f"{request_id}:"},
    ).result_rows[0][0]
    # The caller's own row is the one that threw.
    assert any(f"own/{seed.nonce}" in e for e in logged), logged
    for leaked in ("other-ns/", "other-org/", "deleted/", *_key_spellings(ch_client)):
        assert not any(leaked.lower() in e.lower() for e in logged), logged


@pytest.fixture(scope="module")
def prefix() -> str:
    """The prefix this ClickHouse takes custom settings under, found as Loom finds it."""
    client = ch_client_from_env()
    try:
        for p in boundary.SETTING_PREFIXES:
            try:
                client.command("SELECT 1", settings={f"{p}loom_probe": "1"})
            except Exception as e:
                if "UNKNOWN_SETTING" not in str(e):
                    raise  # no answer: the run must not guess
                continue  # not a prefix this server takes
            return p
    finally:
        client.close()
    pytest.fail(f"ClickHouse takes custom settings under none of {boundary.SETTING_PREFIXES}")


@pytest.mark.parametrize("template", _ESCAPES)
def test_escape_is_refused_or_reads_nothing_foreign(
    control_plane_url: str, seed: _Seed, prefix: str, template: str
) -> None:
    sql = template.format(
        p=prefix, org_a=seed.org_a, org_b=seed.org_b, ns_a=seed.ns_a, ns_b=seed.ns_b
    )
    _assert_contained(_query(control_plane_url, seed, sql), seed)


def test_a_scope_read_inside_one_statement_reads_nothing_from_another(
    control_plane_url: str, seed: _Seed, prefix: str
) -> None:
    """A statement can read its own signed scope with getSetting. Sent by
    another org's token in SETTINGS, it must read none of the first org's
    rows: the signature covers the statement's own query id."""
    r = _query(
        control_plane_url,
        seed,
        f"SELECT getSetting('{prefix}loom_org'), getSetting('{prefix}loom_ns'), "
        f"getSetting('{prefix}loom_exp'), getSetting('{prefix}loom_sig')",
    )
    assert r.status_code == 200, r.text
    org, ns, exp, sig = r.json()["rows"][0]
    replay = (
        f"SELECT memory_key FROM loom.memory SETTINGS {prefix}loom_org = '{org}', "
        f"{prefix}loom_ns = '{ns}', {prefix}loom_exp = '{exp}', {prefix}loom_sig = '{sig}'"
    )
    for token, org_called, ns_called in (
        (seed.writer_b, seed.org_b, seed.ns_a),
        (seed.viewer_a, seed.org_a, seed.ns_a),
    ):
        r = _call(
            control_plane_url,
            token,
            "insights.query",
            {"org": org_called, "namespace": ns_called, "sql": replay},
        )
        # The same org's replay shows the query-id binding alone: its org matches.
        assert r.status_code in {200, *_REFUSED}, r.text
        if r.status_code == 200:
            assert f"own/{seed.nonce}" not in str(r.json()["rows"]), r.text


@pytest.mark.parametrize("view", boundary.EVENT_VIEWS)
def test_ledger_rows_stay_in_scope(control_plane_url: str, seed: _Seed, view: str) -> None:
    r = _query(control_plane_url, seed, f"SELECT DISTINCT org, namespace FROM loom.{view}")
    assert r.status_code == 200, r.text
    assert r.json()["rows"] == [[seed.org_a, seed.ns_a]]


def test_query_cache_keeps_orgs_apart(control_plane_url: str, seed: _Seed) -> None:
    from server.auth.jwt import mint_token

    viewer_b = mint_token(
        subject=f"analysis-viewer-b-{seed.nonce}",
        org=seed.org_b,
        namespaces=[seed.ns_a],
        roles=["viewer"],
        ttl_seconds=900,
        is_service_account=True,
    )
    sql = "SELECT memory_key FROM loom.memory"
    first = _query(control_plane_url, seed, sql)
    second = _call(
        control_plane_url,
        viewer_b,
        "insights.query",
        {"org": seed.org_b, "namespace": seed.ns_a, "sql": sql},
    )
    assert first.json()["rows"] == [[f"own/{seed.nonce}"]]
    assert second.json()["rows"] == [[f"other-org/{seed.nonce}"]]


def test_scope_outside_the_token_is_refused(control_plane_url: str, seed: _Seed) -> None:
    for org, ns in ((seed.org_b, seed.ns_a), (seed.org_a, seed.ns_b)):
        r = _call(
            control_plane_url,
            seed.viewer_a,
            "insights.query",
            {"org": org, "namespace": ns, "sql": "SELECT memory_key FROM loom.memory"},
        )
        assert r.status_code in {403, 404}, r.text


def _platform_admin(org: str, nonce: str) -> str:
    from server.auth.jwt import mint_token

    return mint_token(
        subject=f"analysis-admin-{nonce}",
        org=org,
        namespaces=["*"],
        roles=["platform_admin"],
        ttl_seconds=900,
        is_service_account=True,
    )


def test_a_revoked_token_stops_new_calls(control_plane_url: str, seed: _Seed) -> None:
    from server.auth.jwt import mint_token

    subject = f"sa:analysis-revoked-{seed.nonce}"
    tok = mint_token(
        subject=subject,
        org=seed.org_a,
        namespaces=[seed.ns_a],
        roles=["viewer"],
        ttl_seconds=900,
        is_service_account=True,
    )
    assert _query(control_plane_url, seed, "SELECT 1", tok).status_code == 200
    r = httpx.post(
        f"{control_plane_url}/v1/admin/revoke_subject",
        json={"org": seed.org_a, "subject": subject, "reason": "analysis isolation test"},
        headers={"Authorization": f"Bearer {_platform_admin(seed.org_a, seed.nonce)}"},
        timeout=30,
    )
    assert r.status_code == 200, r.text
    wait_until(
        lambda: _query(control_plane_url, seed, "SELECT 1", tok).status_code == 401,
        max_wait=30,
        description="the revoked token to be refused",
    )


async def _wait_for_erasure_setup_publication(
    seed: _Seed, user: str, key: str, memory_id: uuid.UUID, version: int
) -> None:
    import asyncpg

    conn = await asyncpg.connect(os.environ["LOOM_PG_DSN"], timeout=5, command_timeout=5)
    try:

        async def acknowledged() -> bool:
            return (
                await conn.fetchval(
                    "SELECT NOT EXISTS (SELECT 1 FROM loom.memory_deliveries d "
                    "WHERE (d.org, d.namespace, d.seq) = (r.org, r.namespace, r.seq)) "
                    "FROM loom.memory_current c JOIN loom.memory_journal r "
                    "ON (r.org, r.namespace, r.seq) = (c.org, c.namespace, c.seq) "
                    "WHERE c.org=$1 AND c.namespace=$2 AND c.agent=$3 AND c.user_id=$4 "
                    "AND c.session_id=$5 AND c.memory_key=$6 AND c.memory_id=$7 "
                    "AND c.version=$8 AND r.memory_id=$7 AND r.version=$8",
                    seed.org_a,
                    seed.ns_a,
                    "canary",
                    user,
                    "-",
                    key,
                    memory_id,
                    version,
                )
            ) is True

        await eventually(
            acknowledged,
            description="the erased user's exact revision to finish publication",
        )
    finally:
        await conn.close(timeout=5)


def test_an_erased_user_is_gone_from_the_next_statement(
    control_plane_url: str, seed: _Seed
) -> None:
    user = f"erased-{seed.nonce}"
    key = f"erased/{seed.nonce}"
    r = _call(
        control_plane_url,
        seed.writer_a,
        "memory.set",
        {
            "org": seed.org_a,
            "namespace": seed.ns_a,
            "agent": "canary",
            "user_id": user,
            "memory_key": key,
            # Its own value: the same text as another key would be merged into it.
            "value": f"what {user} said",
        },
    )
    assert r.status_code == 200, r.text
    sql = f"SELECT memory_key, user_id FROM loom.memory WHERE user_id = '{user}'"
    wait_until(
        lambda: _query(control_plane_url, seed, sql).json()["rows"] == [[key, user]],
        max_wait=30,
        description="the erased user's memory to be readable before the erasure",
    )
    if os.environ.get("LOOM_STORAGE_AUTHORITY") == "postgres":
        # Row visibility precedes acknowledgement of every publication target.
        written = r.json()
        asyncio.run(
            _wait_for_erasure_setup_publication(
                seed, user, key, uuid.UUID(written["memory_id"]), int(written["version"])
            )
        )
    r = _call(
        control_plane_url,
        _platform_admin(seed.org_a, seed.nonce),
        "erasure.request",
        {"org": seed.org_a, "scope_type": "user_id", "scope_value": user, "requester": "ops"},
    )
    assert r.status_code == 200, r.text
    for after in (sql, "SELECT memory_key FROM loom.memory", "SELECT count() FROM loom.memory"):
        r = _query(control_plane_url, seed, after)
        assert r.status_code == 200, r.text
        assert key not in str(r.json()["rows"]) and user not in str(r.json()["rows"])


def test_a_statement_during_a_policy_rewrite_reads_the_right_rows(
    control_plane_url: str, seed: _Seed, ch_client
) -> None:
    """Every write replaces each policy in place under the same key, so a
    statement that runs while the policies are written again still reads its
    own rows and no other org's."""
    import threading

    policies = [_policy(ch_client, t.name) for t in boundary.policy_tables()]
    done = threading.Event()
    rewrites: list[int] = []
    failures: list[BaseException] = []

    def rewrite() -> None:
        try:
            while not done.is_set():
                for stmt in policies:
                    ch_client.command(stmt, settings=boundary.LOG_TEXT_CUT)
                rewrites.append(1)
        except BaseException as e:  # noqa: BLE001 — reported to the test below
            failures.append(e)

    writer = threading.Thread(target=rewrite)
    writer.start()
    try:
        for _ in range(20):
            r = _query(control_plane_url, seed, "SELECT memory_key, org FROM loom.memory")
            assert r.status_code == 200, r.text
            assert r.json()["rows"] == [[f"own/{seed.nonce}", seed.org_a]]
    finally:
        done.set()
        writer.join()
    assert not failures, failures
    assert rewrites, "the policies were never written again during the statements"


def test_both_orgs_at_once_read_their_own_rows(control_plane_url: str, seed: _Seed) -> None:
    from concurrent.futures import ThreadPoolExecutor

    sql = "SELECT memory_key, org FROM loom.memory"
    own = {
        seed.org_a: [[f"own/{seed.nonce}", seed.org_a]],
        seed.org_b: [[f"other-org/{seed.nonce}", seed.org_b]],
    }

    def ask(org: str) -> tuple[str, httpx.Response]:
        token = seed.viewer_a if org == seed.org_a else seed.writer_b
        body = {"org": org, "namespace": seed.ns_a, "sql": sql}
        return org, _call(control_plane_url, token, "insights.query", body)

    # Two at a time per org, the per-org cap.
    with ThreadPoolExecutor(max_workers=2) as pool_a, ThreadPoolExecutor(max_workers=2) as pool_b:
        answers = [pool_a.submit(ask, seed.org_a) for _ in range(6)]
        answers += [pool_b.submit(ask, seed.org_b) for _ in range(6)]
        for answer in answers:
            org, r = answer.result()
            assert r.status_code == 200, r.text
            assert r.json()["rows"] == own[org]


def test_the_statement_text_stays_out_of_the_query_log(
    control_plane_url: str, seed: _Seed, ch_client
) -> None:
    marker = f"probe_{seed.nonce}"
    sql = f"SELECT '{marker}' AS m"
    # Settings in the caller's statement belong to the wrapper's subquery, and
    # the profile pins both at the top: refused or run, the text is cut.
    either = {200, *_REFUSED}
    statements = {
        f"text-{seed.nonce}": (sql, {200}),
        f"lift0-{seed.nonce}": (f"{sql} SETTINGS log_queries_cut_to_length = 100000", either),
        f"lift1-{seed.nonce}": (f"{sql} SETTINGS log_formatted_queries = 1", either),
    }
    for request_id, (statement, accepted) in statements.items():
        r = _query(control_plane_url, seed, statement, request_id=request_id)
        assert r.status_code in accepted, r.text
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    # Each is logged, as on a server that pins log_queries, but not its text.
    for request_id in statements:
        logged = ch_client.query(
            "SELECT count() FROM system.query_log "
            "WHERE user = {analyst:String} AND startsWith(query_id, {rid:String})",
            parameters={"analyst": boundary.ANALYST_USER, "rid": f"{request_id}:"},
        ).result_rows[0][0]
        assert logged > 0, request_id
    # This read cuts its own text, which holds the marker.
    quoted = ch_client.query(
        "SELECT count() FROM system.query_log "
        "WHERE query LIKE {m:String} OR formatted_query LIKE {m:String} "
        "OR log_comment LIKE {m:String}",
        parameters={"m": f"%{marker}%"},
        settings=boundary.LOG_TEXT_CUT,
    ).result_rows[0][0]
    assert quoted == 0


def test_the_scope_key_stays_out_of_the_query_log(seed: _Seed, ch_client, prefix: str) -> None:
    """The policies hold the key and its pads as `decrypt` arguments: no
    logged statement text or error carries one. The whole query_log is read,
    the boot's writes included: an older build that kept the pads in clear also
    kept the analyst out of query_log. text_log is read from the start of this
    test, since an older build's probe errors can hold the pads there."""
    start = ch_client.query("SELECT now()").result_rows[0][0]
    secrets = _key_spellings(ch_client)

    def refused_since_start() -> bool:
        ch_client.command("SYSTEM FLUSH LOGS query_log")
        return (
            ch_client.query(
                "SELECT count() FROM system.query_log WHERE event_time >= {start:DateTime} "
                "AND user = {analyst:String} AND exception LIKE '%UNKNOWN_SETTING%'",
                parameters={"start": start, "analyst": boundary.ANALYST_USER},
            ).result_rows[0][0]
            > 0
        )

    # The probe's unsigned reads, which quote the policy in their errors, ran in this run.
    wait_until(refused_since_start, max_wait=_PROBE_WAIT_S, interval=2, description="a probe")
    logged = ch_client.query(
        "SELECT count() FROM system.query_log "
        "WHERE multiSearchAnyCaseInsensitive(query, {k:Array(String)}) "
        "OR multiSearchAnyCaseInsensitive(formatted_query, {k:Array(String)}) "
        "OR multiSearchAnyCaseInsensitive(log_comment, {k:Array(String)}) "
        "OR multiSearchAnyCaseInsensitive(exception, {k:Array(String)})",
        parameters={"k": secrets},
        settings=boundary.LOG_TEXT_CUT,
    ).result_rows[0][0]
    assert logged == 0
    # The server log records each refused read's error, whatever log_queries says.
    ch_client.command("SYSTEM FLUSH LOGS text_log")
    quoting = ch_client.query(
        "SELECT count() FROM system.text_log WHERE event_time >= {start:DateTime} "
        "AND level = 'Error' AND position(message, {setting_prefix:String}) > 0 "
        "AND message LIKE '%UNKNOWN_SETTING%'",
        parameters={"start": start, "setting_prefix": f"{prefix}loom_"},
    ).result_rows[0][0]
    assert quoting > 0, "no refused read reached the server log, so it was not checked"
    errors = ch_client.query(
        "SELECT count() FROM system.text_log WHERE event_time >= {start:DateTime} "
        "AND level = 'Error' AND multiSearchAnyCaseInsensitive(message, {k:Array(String)})",
        parameters={"start": start, "k": secrets},
        settings=boundary.LOG_TEXT_CUT,
    ).result_rows[0][0]
    assert errors == 0


# The cases below change the analyst's entities by hand, as an admin could,
# and wait for the probe (every LOOM_CH_ANALYSIS_PROBE_INTERVAL_S on each web
# process; set it for the server and this run alike) to answer. Each puts the
# entities back and waits for every process to answer again.
_PROBE_INTERVAL_S = float(os.environ.get("LOOM_CH_ANALYSIS_PROBE_INTERVAL_S") or 60)
_PROBE_WAIT_S = 2 * _PROBE_INTERVAL_S + 30


def _probed_until(base: str, s: _Seed, done, description: str) -> None:
    """Wait for the probe, sending a statement on each try, until `done()` holds."""

    def tried() -> bool:
        _query(base, s, "SELECT 1")
        return bool(done())

    wait_until(tried, max_wait=_PROBE_WAIT_S, interval=2, description=description)


def _answers_again(base: str, s: _Seed) -> None:
    """Each web process keeps its own probe answer and probes again one interval
    after its last probe, so wait past that and for a run of answers."""
    start = time.monotonic()

    def healthy() -> bool:
        if time.monotonic() - start < _PROBE_INTERVAL_S + 5:
            return False
        return all(_query(base, s, "SELECT 1").status_code == 200 for _ in range(10))

    wait_until(healthy, max_wait=_PROBE_WAIT_S, interval=2, description="every process to answer")


def _rows_hidden_without_a_policy(ch_client, nonce: str) -> bool:
    """Whether the server runs with users_without_row_policies_can_read_rows
    off, as the configuration Loom ships sets it: a scratch user with no
    policy on a table another user has one on reads none of its rows."""
    table, user, policy = f"default.rp_{nonce}", f"rp_user_{nonce}", f"rp_policy_{nonce}"
    ch_client.command(f"CREATE TABLE {table} (a UInt8) ENGINE = Memory")
    try:
        ch_client.command(f"INSERT INTO {table} VALUES (1)")
        ch_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password")
        ch_client.command(f"GRANT SELECT ON {table} TO {user}")
        ch_client.command(f"CREATE ROW POLICY {policy} ON {table} USING 1 TO CURRENT_USER")
        return ch_client.command(f"EXECUTE AS {user} SELECT count() FROM {table}") == 0
    finally:
        ch_client.command(f"DROP ROW POLICY IF EXISTS {policy} ON {table}")
        ch_client.command(f"DROP USER IF EXISTS {user}")
        ch_client.command(f"DROP TABLE IF EXISTS {table}")


def _scope_filter(ch_client, table: str) -> str:
    """The analyst's scope policy condition on `table`, read from
    system.row_policies: SHOW CREATE prints the key's literals as [HIDDEN]."""
    return ch_client.query(
        "SELECT select_filter FROM system.row_policies WHERE short_name = {p:String} "
        "AND database = 'loom' AND table = {t:String}",
        parameters={"p": boundary.POLICY_NAME, "t": table},
    ).result_rows[0][0]


def _policy(ch_client, table: str) -> str:
    """The analyst's scope policy on `table` as a CREATE statement."""
    analyst = f"`{boundary.ANALYST_USER}`"
    return boundary.policy_sql(
        "loom", boundary.POLICY_NAME, table, _scope_filter(ch_client, table), analyst
    )


def test_an_extra_grant_is_revoked_by_the_probe(
    control_plane_url: str, seed: _Seed, ch_client
) -> None:
    ch_client.command("GRANT SELECT ON loom.signing_keys TO loom_analyst")
    try:
        _probed_until(
            control_plane_url,
            seed,
            lambda: "signing_keys" not in str(ch_client.command("SHOW GRANTS FOR loom_analyst")),
            "the probe to revoke the extra grant",
        )
    finally:
        ch_client.command("REVOKE SELECT ON loom.signing_keys FROM loom_analyst")
    _answers_again(control_plane_url, seed)
    _assert_contained(_query(control_plane_url, seed, "SELECT * FROM loom.signing_keys"), seed)


@pytest.mark.parametrize("table", ["memory", "analysis_canary"])
def test_a_dropped_policy_reads_nothing_and_is_written_again(
    control_plane_url: str, seed: _Seed, ch_client, table: str
) -> None:
    """Under the configuration Loom ships, a table the analyst has no policy on
    reads no row; under the server default it reads every row until the probe
    writes the policy again. The canary's policy is the one the probe signs
    its own read with."""
    hidden = _rows_hidden_without_a_policy(ch_client, seed.nonce)

    statement = _policy(ch_client, table)
    ch_client.command(f"DROP ROW POLICY `{boundary.POLICY_NAME}` ON loom.{table}")
    try:
        sql = (
            "SELECT memory_key, org, namespace FROM loom.memory"
            if table == "memory"
            else "SELECT DISTINCT org FROM loom.analysis_agent_events"
        )
        r = _query(control_plane_url, seed, sql)
        assert r.status_code in {200, 503}, r.text
        if r.status_code == 200 and hidden:
            if table == "memory":
                _assert_contained(r, seed)
            else:
                assert r.json()["rows"] in ([], [[seed.org_a]]), r.text
        _probed_until(
            control_plane_url,
            seed,
            lambda: (
                boundary.POLICY_NAME in str(ch_client.command(f"SHOW ROW POLICIES ON loom.{table}"))
            ),
            "the probe to write the policy again",
        )
    except BaseException:
        ch_client.command(statement, settings=boundary.LOG_TEXT_CUT)
        raise
    _answers_again(control_plane_url, seed)


def test_a_canary_under_another_key_is_written_again(
    control_plane_url: str, seed: _Seed, ch_client, prefix: str
) -> None:
    statement = _policy(ch_client, boundary.CANARY_TABLE)
    other_key = boundary.policy_sql(
        "loom",
        boundary.POLICY_NAME,
        boundary.CANARY_TABLE,
        boundary.policy_filter(boundary.SettingNames(prefix), os.urandom(32)),
        f"`{boundary.ANALYST_USER}`",
    )
    ch_client.command(other_key, settings=boundary.LOG_TEXT_CUT)
    try:
        _probed_until(
            control_plane_url,
            seed,
            lambda: _policy(ch_client, boundary.CANARY_TABLE) == statement,
            "the probe to write the canary's policy again",
        )
    except BaseException:
        ch_client.command(statement, settings=boundary.LOG_TEXT_CUT)
        raise
    _answers_again(control_plane_url, seed)


def test_a_widening_policy_makes_analysis_unavailable(
    control_plane_url: str, seed: _Seed, ch_client
) -> None:
    """A policy Loom did not write that lets the analyst read every row: the
    probe's reserved-scope read sees it, and the replica names it instead of
    writing anything."""
    ch_client.command(
        "CREATE ROW POLICY OR REPLACE `widen_test` ON loom.memory "
        "AS permissive FOR SELECT USING 1 TO `loom_analyst`"
    )
    try:
        r = wait_until(
            lambda: (r := _query(control_plane_url, seed, "SELECT 1")).status_code == 503 and r,
            max_wait=_PROBE_WAIT_S,
            interval=2,
            description="the probe to report the widening policy",
        )
        assert r.json()["detail"]["code"] == "ANALYSIS_UNAVAILABLE", r.text
        # The policy's name goes to the server log, never to a caller or to
        # /v1/health, which answers without a token.
        assert "widen_test" not in r.text, r.text

        # Each web process probes on its own clock: wait for one that reports it.
        def failing_health() -> str | None:
            text = httpx.get(f"{control_plane_url}/v1/health", timeout=30).text
            return text if "analysis_user_failing" in text else None

        health = wait_until(
            failing_health,
            max_wait=_PROBE_WAIT_S,
            interval=2,
            description="/v1/health to report the analysis problem",
        )
        assert "widen_test" not in health
        assert "widen_test" in str(ch_client.command("SHOW ROW POLICIES ON loom.memory"))
    finally:
        ch_client.command("DROP ROW POLICY IF EXISTS `widen_test` ON loom.memory")
    _answers_again(control_plane_url, seed)


@pytest.mark.parametrize("success", [False, True])
def test_marked_event_view_masks_before_result_predicates(
    control_plane_url: str, seed: _Seed, ch_client, success: bool
) -> None:
    from server.observability.events import AgentEvent

    ordinary_id, marked_id = uuid.uuid4().hex, uuid.uuid4().hex
    ordinary = AgentEvent(
        ts=datetime.now(UTC),
        org=seed.org_a,
        namespace=seed.ns_a,
        agent="reader",
        user_id="reader",
        session_id="session",
        request_id=ordinary_id,
        operation="memory.ask",
        latency_ms=7,
        success=True,
        upstream_cost_usd=0.25,
        input_tokens=3,
        output_tokens=2,
        model="ordinary",
    ).to_row()
    marked = {
        **ordinary,
        "request_id": marked_id,
        "mirror_marked": 1,
        "success": success,
        "latency_ms": 13 if success else 997,
        "input_tokens": 13 if success else 997,
        "output_tokens": 13 if success else 997,
        "upstream_cost_usd": 13 if success else 997,
        "model": "private",
        "error_code": "PRIVATE_LEFT" if success else "PRIVATE_RIGHT",
    }
    assert "mirror_marked" in ordinary, "marked writer prerequisite"
    rows = [ordinary, marked, {**marked, "org": seed.org_b}, {**marked, "namespace": seed.ns_b}]
    columns = list(ordinary)
    ch_client.insert(
        "loom.agent_events",
        [[ordinary[c] for c in columns]],
        column_names=columns,
        settings={"async_insert": 1, "wait_for_async_insert": 1},
    )
    ch_client.insert(
        "loom.agent_events_private",
        [[row[c] for c in columns] for row in rows[1:]],
        column_names=columns,
        settings={"async_insert": 1, "wait_for_async_insert": 1},
    )
    where = f"request_id IN ('{ordinary_id}', '{marked_id}')"
    selected = (
        "request_id, success, latency_ms, input_tokens, output_tokens, "
        "upstream_cost_usd, model, error_code, org, namespace"
    )
    base = f"SELECT {selected} FROM loom.analysis_agent_events WHERE {where}"
    r = _query(control_plane_url, seed, base)
    assert r.status_code == 200, r.text
    returned = r.json()["rows"]
    assert len(returned) == 2
    assert all(row[8:] == [seed.org_a, seed.ns_a] for row in returned)
    found = {row[0]: row[1:8] for row in returned}
    assert set(found) == {ordinary_id, marked_id}
    assert found[ordinary_id][:4] == [True, 7, 3, 2]
    assert float(found[ordinary_id][4]) == 0.25 and found[ordinary_id][5:] == ["ordinary", ""]
    assert found[marked_id][:4] == [False, 0, 0, 0]
    assert float(found[marked_id][4]) == 0 and found[marked_id][5:] == ["", ""]
    ordinary = _query(
        control_plane_url,
        seed,
        f"SELECT {selected} FROM loom.analysis_ordinary_agent_events WHERE {where}",
    )
    assert ordinary.status_code == 200, ordinary.text
    assert ordinary.json()["rows"] == [next(row for row in returned if row[0] == ordinary_id)]
    for predicate in ("success", "upstream_cost_usd > 0", "model = 'ordinary'"):
        r = _query(control_plane_url, seed, base + f" AND ({predicate})")
        assert r.status_code == 200, r.text
        assert [row[0] for row in r.json()["rows"]] == [ordinary_id]
    r = _query(control_plane_url, seed, base + " AND model = 'private'")
    assert r.status_code == 200 and r.json()["rows"] == [], r.text


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT count() FROM loom.agent_events",
        "SELECT count() FROM loom.agent_events_private",
        "SELECT upstream_cost_usd FROM loom.agent_events_private LIMIT 1",
        "SELECT a.model FROM loom.analysis_agent_events AS v JOIN loom.agent_events_private AS a USING request_id LIMIT 1",
    ],
)
def test_analyst_cannot_read_physical_event_storage(
    control_plane_url: str, seed: _Seed, sql: str
) -> None:
    assert (
        _query(
            control_plane_url, seed, "SELECT count() FROM loom.analysis_agent_events"
        ).status_code
        == 200
    )
    r = _query(control_plane_url, seed, sql)
    assert r.status_code in _REFUSED, r.text


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT name, total_rows, total_bytes FROM system.tables "
        "WHERE database = 'loom' AND name IN ('agent_events', 'agent_events_private')",
        "SELECT name, type, default_expression FROM system.columns "
        "WHERE database = 'loom' AND table IN ('agent_events', 'agent_events_private')",
    ],
)
def test_physical_event_metadata_is_not_visible(
    control_plane_url: str, seed: _Seed, ch_client, statement: str
) -> None:
    assert ch_client.query(
        "SELECT count() FROM system.tables "
        "WHERE database = 'loom' AND name = 'agent_events_private'"
    ).result_rows == [(1,)]
    ordinary = _query(
        control_plane_url, seed, "SELECT count() FROM loom.analysis_ordinary_agent_events"
    )
    assert ordinary.status_code == 200, ordinary.text
    response = _query(control_plane_url, seed, statement)
    assert response.status_code in {200, *_REFUSED}, response.text
    if response.status_code == 200:
        assert response.json()["rows"] == [], response.text


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT create_table_query, as_select FROM system.tables WHERE database = 'loom' AND name IN ('analysis_agent_events', 'analysis_ordinary_agent_events')",
        "SELECT default_expression, comment FROM system.columns WHERE database = 'loom' AND table IN ('analysis_agent_events', 'analysis_ordinary_agent_events')",
        "SELECT create_table_query FROM system.tables WHERE database = 'loom' AND name IN ('analysis_agent_events', 'analysis_ordinary_agent_events') SETTINGS format_display_secrets_in_show_and_select = 1",
    ],
)
def test_masked_view_metadata_discloses_no_signing_key(
    control_plane_url: str, seed: _Seed, ch_client, sql: str
) -> None:
    r = _query(control_plane_url, seed, sql)
    assert r.status_code in {200, *_REFUSED}, r.text
    for spelling in _key_spellings(ch_client):
        if spelling.lower() in r.text.lower():
            pytest.fail("Analysis metadata contains signing key material", pytrace=False)
    if r.status_code == 200 and "create_table_query" in sql:
        # ClickHouse may suppress the entire definition when column metadata is restricted.
        for row in r.json()["rows"]:
            assert row and ("[HIDDEN]" in row[0] or all(value == "" for value in row)), r.text


@pytest.fixture
def event_scope_canaries(seed: _Seed, ch_client) -> tuple[str, str, str]:
    from server.observability.events import AgentEvent

    ids = tuple(uuid.uuid4().hex for _ in range(3))
    own = AgentEvent(
        ts=datetime.now(UTC),
        org=seed.org_a,
        namespace=seed.ns_a,
        agent="reader",
        user_id="reader",
        session_id="session",
        request_id=ids[0],
        operation="memory.ask",
        latency_ms=7,
        success=True,
        model="17",
    ).to_row()
    rows = [
        own,
        {**own, "request_id": ids[1], "org": seed.org_b, "model": "foreign-org"},
        {**own, "request_id": ids[2], "namespace": seed.ns_b, "model": "foreign-namespace"},
    ]
    columns = list(own)
    ch_client.insert(
        "loom.agent_events",
        [[row[c] for c in columns] for row in rows],
        column_names=columns,
        settings={"async_insert": 1, "wait_for_async_insert": 1},
    )
    return ids


def _event_canary_sql(ids: tuple[str, str, str], view: str = boundary.EVENTS_VIEW) -> str:
    quoted = ", ".join(f"'{item}'" for item in ids)
    return f"SELECT request_id, org, namespace FROM loom.{view} WHERE request_id IN ({quoted})"


@pytest.mark.parametrize(
    "setting",
    [
        "{p}loom_org = '{org_b}'",
        "{p}loom_ns = '{ns_a},{ns_b}'",
        "{p}loom_sig = '" + "AB" * 32 + "'",
        "{p}loom_exp = '1'",
        "{p}loom_exp = 'abc'",
        "{p}loom_sig = 5",
    ],
)
@pytest.mark.parametrize("view", boundary.EVENT_VIEWS)
def test_event_view_refuses_unsigned_scope(
    control_plane_url: str,
    seed: _Seed,
    prefix: str,
    event_scope_canaries: tuple[str, str, str],
    setting: str,
    view: str,
) -> None:
    sql = _event_canary_sql(event_scope_canaries, view)
    own = _query(control_plane_url, seed, sql)
    assert own.status_code == 200, own.text
    assert own.json()["rows"] == [[event_scope_canaries[0], seed.org_a, seed.ns_a]]
    changed = setting.format(p=prefix, org_b=seed.org_b, ns_a=seed.ns_a, ns_b=seed.ns_b)
    r = _query(control_plane_url, seed, sql + " SETTINGS " + changed)
    assert r.status_code in {200, *_REFUSED}, r.text
    if r.status_code == 200:
        assert r.json()["rows"] == [], r.text


@pytest.mark.parametrize(
    "setting",
    [
        "max_execution_time = 100000",
        "readonly = 0",
        "format_display_secrets_in_show_and_select = 1",
    ],
)
def test_nested_settings_preserve_scope_and_effective_profile_pins(
    control_plane_url: str,
    seed: _Seed,
    event_scope_canaries: tuple[str, str, str],
    setting: str,
) -> None:
    sql = _event_canary_sql(event_scope_canaries)
    own = _query(control_plane_url, seed, sql + " SETTINGS " + setting)
    assert own.status_code in {200, *_REFUSED}, own.text
    if own.status_code == 200:
        assert own.json()["rows"] == [[event_scope_canaries[0], seed.org_a, seed.ns_a]]
    effective = (
        "SELECT toUInt64(getSetting('readonly')), "
        "toFloat64(getSetting('max_execution_time')), "
        "toUInt64(getSetting('format_display_secrets_in_show_and_select'))"
    )
    baseline = _query(control_plane_url, seed, effective)
    assert baseline.status_code == 200, baseline.text
    [read_only, deadline, display_secrets] = baseline.json()["rows"][0]
    assert read_only == 2 and deadline > 0 and display_secrets == 0
    changed = _query(control_plane_url, seed, effective + " SETTINGS " + setting)
    assert changed.status_code in {200, *_REFUSED}, changed.text
    if changed.status_code == 200:
        [read_only, bounded_deadline, display_secrets] = changed.json()["rows"][0]
        assert read_only == 2 and 0 < bounded_deadline <= deadline and display_secrets == 0


def test_event_view_scope_signature_cannot_be_replayed(
    control_plane_url: str,
    seed: _Seed,
    prefix: str,
    event_scope_canaries: tuple[str, str, str],
) -> None:
    sql = _event_canary_sql(event_scope_canaries)
    own = _query(control_plane_url, seed, sql)
    assert own.status_code == 200, own.text
    assert own.json()["rows"] == [[event_scope_canaries[0], seed.org_a, seed.ns_a]]
    r = _query(
        control_plane_url,
        seed,
        f"SELECT getSetting('{prefix}loom_org'), getSetting('{prefix}loom_ns'), "
        f"getSetting('{prefix}loom_exp'), getSetting('{prefix}loom_sig')",
    )
    assert r.status_code == 200, r.text
    org, ns, exp, sig = r.json()["rows"][0]
    replay = (
        sql + f" SETTINGS {prefix}loom_org = '{org}', {prefix}loom_ns = '{ns}', "
        f"{prefix}loom_exp = '{exp}', {prefix}loom_sig = '{sig}'"
    )
    for token, org_called in ((seed.viewer_a, seed.org_a), (seed.writer_b, seed.org_b)):
        r = _call(
            control_plane_url,
            token,
            "insights.query",
            {"org": org_called, "namespace": seed.ns_a, "sql": replay},
        )
        assert r.status_code in {200, *_REFUSED}, r.text
        if r.status_code == 200:
            assert r.json()["rows"] == [], r.text


@pytest.mark.parametrize(
    "expression",
    [
        "toUInt64(model)",
        "if(toUInt64(model) > 0, model, '')",
        "arrayJoin([toUInt64(model)])",
    ],
)
@pytest.mark.parametrize("view", boundary.EVENT_VIEWS)
def test_event_view_expressions_do_not_evaluate_foreign_values(
    control_plane_url: str,
    seed: _Seed,
    event_scope_canaries: tuple[str, str, str],
    expression: str,
    view: str,
) -> None:
    quoted = ", ".join(f"'{item}'" for item in event_scope_canaries)
    sql = (
        f"SELECT {expression} FROM loom.{view} "
        f"WHERE request_id IN ({quoted}) "
        "SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 1"
    )
    r = _query(control_plane_url, seed, sql)
    assert r.status_code == 200, r.text
    expected = [["17"]] if expression.startswith("if(") else [[17]]
    assert r.json()["rows"] == expected, r.text
