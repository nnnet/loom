"""The resolver at 20,000 names: a known mention keeps its stored mapping every time it is
written, and a near spelling joins the same stored name whatever order the namespace's
names arrived in.

Three namespaces of one org hold the same 20,000 stored names, each filed under its
blocking keys with a map row, inserted in another order and in batches of another size;
every 500th name is joined to the next. Near spellings of names spread over the whole
sorted list (one letter dropped, or a hyphen for the space) are then written in another
order and grouping in each namespace, beside the joined names. Run in process against a
live ClickHouse; skips without LOOM_CH_HOST."""

from __future__ import annotations

import random
from collections import Counter
from collections.abc import AsyncIterator, Iterable
from typing import Any

import pytest

from server.memory.app import identity as identity_app
from server.memory.app.entity_resolution import resolve_entities_for_write
from server.memory.store import entity_identity as identity
from tests.integration._resources import unique_org

NAMES = 20_000
# Six-letter words of three syllables: 100 first words and 200 second words make the
# names, so each first word's 200 names share its blocking keys.
_SYLLABLES = [c + v for c in "bdfgklmnprstvz" for v in "aeiou"]


def _corpus() -> list[str]:
    rng = random.Random(20_000)
    words = sorted({"".join(rng.sample(_SYLLABLES, 3)) for _ in range(2000)})
    firsts = words[:100]
    rng.shuffle(words)
    seconds = [w for w in words if w not in firsts][:200]
    return sorted(f"{a} {b}" for a in firsts for b in seconds)


CORPUS = _corpus()
# The known mentions: every 500th name, joined to the name after it.
JOINED = {CORPUS[i]: CORPUS[i + 1] for i in range(0, NAMES, 500)}
# Near spellings of names across the sorted list, none of them joined: the second last
# letter dropped, where no other name drops to the same spelling, or a hyphen for the space.
_DROPPED = Counter(n[:-2] + n[-1] for n in CORPUS)
NEAR = {
    **{s: n for n in CORPUS[250::397] if _DROPPED[s := n[:-2] + n[-1]] == 1},
    **{n.replace(" ", "-"): n for n in CORPUS[1250::2000]},
}
# How each namespace's names are inserted: an order and a batch size.
SEEDED = {
    "sorted": (CORPUS, 5_000),
    "reversed": (CORPUS[::-1], 5_000),
    "shuffled": (random.Random(7).sample(CORPUS, NAMES), 3_000),
}


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


def _batches(names: list[str], size: int) -> Iterable[list[str]]:
    return (names[i : i + size] for i in range(0, len(names), size))


async def _seed(ch: Any, org: str, namespace: str, names: list[str], size: int) -> None:
    """`names` stored as a write stores them, `size` at a time: keys, then map rows."""
    for batch in _batches(names, size):
        await identity.insert_keys(ch, identity.key_rows(org, namespace, batch))
        rows = [
            {
                "org": org,
                "namespace": namespace,
                "mention_text": n,
                "canonical_text": JOINED.get(n, n),
                "strategy": "fuzzy" if n in JOINED else "self",
            }
            for n in batch
        ]
        await identity.insert_map_rows(ch, rows)


async def _map_versions(ch: Any, org: str, namespace: str, names: list[str]) -> dict[str, int]:
    """The newest map row version of each of `names`: a rewrite raises it, and a merge
    that folds the rewrite into one row keeps the raised version."""
    rows = await ch.query_all(
        "SELECT mention_text, max(version) AS v FROM loom.entity_canonical_map"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND mention_text IN {names:Array(String)} GROUP BY mention_text"
        " SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": namespace, "names": names},
    )
    return {str(r["mention_text"]): int(r["v"]) for r in rows}


async def _write_near_spellings(ch: Any, org: str, namespace: str) -> None:
    """The near spellings and the known mentions, written in this namespace's way: all in
    one write, one near spelling a write from the last, or seven a write in a shuffled
    order with every known mention in each."""
    near, known = list(NEAR), list(JOINED)
    if namespace == "sorted":
        await resolve_entities_for_write(org, namespace, near + known, ch=ch)
    elif namespace == "reversed":
        for name in near[::-1]:
            await resolve_entities_for_write(org, namespace, [name], ch=ch)
        await resolve_entities_for_write(org, namespace, known, ch=ch)
    else:
        shuffled = random.Random(11).sample(near, len(near))
        for batch in _batches(shuffled, 7):
            await resolve_entities_for_write(org, namespace, batch + known, ch=ch)


async def test_resolution_at_20000_names_is_independent_of_insertion_order(ch: Any) -> None:
    """Fails when a near spelling joins another name, or none, in one insertion order, or
    when a write maps a known mention again."""
    assert len(set(CORPUS)) == NAMES and not set(NEAR) & set(CORPUS)
    org = unique_org("entity-scale")
    seeded: dict[str, dict[str, int]] = {}
    for namespace, (names, size) in SEEDED.items():
        await _seed(ch, org, namespace, names, size)
        seeded[namespace] = await _map_versions(ch, org, namespace, list(JOINED))
        assert len(seeded[namespace]) == len(JOINED), namespace
    expected = {**NEAR, **JOINED}
    for namespace in SEEDED:
        await _write_near_spellings(ch, org, namespace)
        # Every known mention written again, twice more.
        for _ in range(2):
            await resolve_entities_for_write(org, namespace, list(JOINED), ch=ch)
        mapped = await identity.map_rows(ch, org=org, namespace=namespace, names=list(expected))
        assert {n: r.canonical for n, r in mapped.items()} == expected, namespace
        assert await _map_versions(ch, org, namespace, list(JOINED)) == seeded[namespace], namespace
        # A read answers each known mention under its stored head.
        found = await identity_app.resolve(org, namespace, list(JOINED), op="it.scale", ch=ch)
        assert not found.degraded, namespace
        assert {n: found.display(n) for n in JOINED} == JOINED, namespace
