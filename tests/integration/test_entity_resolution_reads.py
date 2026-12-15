"""The resolver reads only its new mentions' blocking keys, at the lengths each key
allows, however many names a key holds.

`loom.entity_name_keys` is copied into a private database, one part after a merge, so
the granules a read selects are those of the rows it asks for. Two hot `p:` keys hold
200,000 names each: `north`, spread over 200 lengths, which the new `northwind analytcs`
reads at five of them, and `south`, all at the lengths of the known `southwind trading`,
which a read of that name's keys would read whole. The resolver's granules are compared
with those of a read of exactly the rows the new name's keys ask for. The rows and
granules come from `system.query_log`. Skips without LOOM_CH_HOST."""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core.ch import query_tag
from server.memory.app.entity_resolution import resolve_entities_for_write
from server.memory.domain.entity_blocking import query_keys
from server.memory.domain.graph_quality import compact_canonical
from server.memory.store import entity_identity as identity
from tests.integration._resources import unique_org

NS = "keys"
HOT = 200_000
# The lengths the `north` key's names spread over, 1,000 names at each.
HOT_LENGTHS = 200
STORED, KNOWN, NEW = "northwind analytics", "southwind trading", "northwind analytcs"


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def db(ch: Any) -> AsyncIterator[str]:
    """A private database holding a copy of the keys table, as the schema defines it."""
    name = f"it_entity_keys_{secrets.token_hex(4)}"
    await ch.execute(f"CREATE DATABASE {name}")
    try:
        await ch.execute(f"CREATE TABLE {name}.entity_name_keys AS {identity.KEYS}")
        yield name
    finally:
        await ch.execute(f"DROP DATABASE IF EXISTS {name} SYNC")


class _PrivateKeys:
    """The resolver's client, with the keys table read and written in `db`."""

    def __init__(self, ch: Any, db: str) -> None:
        self.ch = ch
        self.table = f"{db}.entity_name_keys"

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        return await self.ch.query_all(sql.replace(identity.KEYS, self.table), params, **kw)

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        await self.ch.insert(self.table if table == identity.KEYS else table, rows, settings)


async def _hot(ch: Any, table: str, org: str, key: str, length: str) -> None:
    """`HOT` names filed under the `p` key `key`, at the lengths `length` gives each."""
    await ch.execute(
        f"INSERT INTO {table} (org, namespace, kind, key, clen, name)"
        f" SELECT {{org:String}}, {{ns:String}}, 'p', {{key:String}}, {length},"
        " concat({key:String}, ' hot ', toString(number)) FROM numbers({n:UInt32})",
        params={"org": org, "ns": NS, "key": key, "n": HOT},
    )


async def _key_reads(ch: Any, table: str, tag: str) -> list[dict[str, Any]]:
    """The rows and granules each read of `table` under `tag` selected."""
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    return await ch.query_all(
        "SELECT read_rows, ProfileEvents['SelectedMarks'] AS marks FROM system.query_log"
        " WHERE position(log_comment, {tag:String}) > 0 AND type = 'QueryFinish'"
        " AND query_kind = 'Select' AND has(tables, {table:String})"
        " AND event_time > now() - INTERVAL 10 MINUTE",
        params={"tag": tag, "table": table},
    )


async def _asked(ch: Any, table: str, org: str, mention: str) -> int:
    """The granules a read of exactly the rows `mention`'s keys match, at the lengths they
    allow, selects."""
    keys = query_keys(mention)
    windowed = sorted(
        {(k.kind, k.key, clen) for k in keys if k.windowed for clen in range(k.lo, k.hi + 1)}
    )
    plain = sorted({(k.kind, k.key) for k in keys if not k.windowed})
    tag = f"it.entity_keys.asked.{secrets.token_hex(4)}"
    with query_tag(tag):
        await ch.query_all(
            f"SELECT count() FROM {table}"
            " WHERE org = {org:String} AND namespace = {ns:String}"
            " AND ((kind, key, clen) IN {windowed:Array(Tuple(String, String, UInt16))}"
            " OR (kind, key) IN {plain:Array(Tuple(String, String))})",
            params={"org": org, "ns": NS, "windowed": windowed, "plain": plain},
        )
    (read,) = await _key_reads(ch, table, tag)
    return int(read["marks"])


async def _resolve(ch: Any, org: str, mentions: list[str]) -> str:
    tag = f"it.entity_keys.{secrets.token_hex(4)}"
    with query_tag(tag):
        await resolve_entities_for_write(org, NS, mentions, ch=ch)
    return tag


async def test_a_write_reads_its_new_names_keys_at_the_lengths_they_allow(ch: Any, db: str) -> None:
    """Fails when the resolver reads a known name's keys, a window key at every length,
    or a key's names past the ones it asks for."""
    org = unique_org("entity-keys")
    keys = _PrivateKeys(ch, db)
    await identity.insert_keys(keys, identity.key_rows(org, NS, [STORED, KNOWN]))
    await identity.insert_map_rows(
        ch,
        [
            {"org": org, "namespace": NS, "mention_text": n, "canonical_text": n}
            for n in (STORED, KNOWN)
        ],
    )
    await _hot(ch, keys.table, org, "north", f"10 + number % {HOT_LENGTHS}")
    await _hot(ch, keys.table, org, "south", str(len(compact_canonical(KNOWN))))
    await ch.execute(f"OPTIMIZE TABLE {keys.table} FINAL")
    (parts,) = await ch.query_all(
        "SELECT count() AS n FROM system.parts"
        " WHERE database = {db:String} AND table = 'entity_name_keys' AND active",
        params={"db": db},
    )
    assert int(parts["n"]) == 1

    # A write that names only a name the map holds reads no key.
    tag = await _resolve(keys, org, [KNOWN.title()])
    assert await _key_reads(ch, keys.table, tag) == []

    # Asked before the write, which files the new name's own keys after its reads.
    asked = await _asked(ch, keys.table, org, NEW)
    tag = await _resolve(keys, org, [KNOWN.title(), NEW.title()])
    reads = await _key_reads(ch, keys.table, tag)
    read_rows = sum(int(r["read_rows"]) for r in reads)
    marks = sum(int(r["marks"]) for r in reads)
    assert reads and marks <= asked, (marks, asked)
    # Five of the `north` key's 200 lengths, about 5,000 names; read whole, either hot key
    # alone is 200,000.
    assert read_rows < HOT // 10, read_rows
    # The key cut its 1,000 names a length at 500, before the stored name; the stored name's
    # other keys found it.
    mapped = await identity.map_rows(ch, org=org, namespace=NS, names=[KNOWN, NEW])
    assert {n: r.canonical for n, r in mapped.items()} == {KNOWN: KNOWN, NEW: STORED}
