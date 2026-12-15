"""What identity on read and the resolver's blocking index cost at the scale they are built
for: 10^6 stored names and 10^4 person decisions in one namespace.

It runs in this process against the ClickHouse `server.settings` names (`LOOM_CH_*`, from
the environment or `.env`), with no server and no provider, and spends nothing. `--build`
writes two namespaces of `--org` straight into the alias map, its blocking index and the
decision table, with the server's own row builders:

- `decided`: `--names` short names (two six-letter words, each second word shared by
  about a thousand names) and 2,000 file names of about 200 characters, each name filed
  under its blocking keys with a map row and every tenth short name joined to the one
  before it; and `--decisions` person decisions, a third each `same`, `different` and
  `not_entity`, over names no other decision names;
- `plain`: the same names and map rows and no decision, the baseline "added" is
  measured from.

`--run` makes each call `--calls` times, one at a time, and reports p50 and p99 with the
round trips to ClickHouse, and the statements, rows and granules a call reads
(`system.query_log`, by the tag the calls ran under):

1. `identity.resolve` of 1 and of 10 asked names, as `facts.list` reads them: in
   `plain`, in `decided` outside the read-your-writes window and inside it (its identity
   key landed), with the added p99 against `plain` and the calls that answered names as
   written (`identity_unavailable`, a slice miss);
2. the identity key read (`namespace_write_marks.identity_keys_within`);
3. a `namespace.taxonomy` miss at `top_n_entities` 500: `identity.resolve_stored` of its
   1,500 ranked names under `SLICE_FRESH_S`, short names and 200-character names;
4. the algebra, `entity_identity.clusters`, over what reads 1 and 3 gathered;
5. `entity.history` with a `prefix` (two-character prefixes of common words, and a path
   segment), with and without `only: "matches"`, against the op's 150 ms budget;
6. a write's resolution (`resolve_entities_for_write`) of 1, 10 and 100 new spellings:
   the rows its key reads select per new name, which grow with the names it maps and not
   with the namespace.

Slices are scaled by `latency_budget_multiplier`: run with `LOOM_LATENCY_BUDGET_MULTIPLIER=1`
for the slice-miss rate a deployment sees. A store with one replica pays no Keeper round
trip for a sequential read: measure the window's cost on a replicated or shared store.

    PYTHONPATH=$PWD .venv/bin/python bench/entity_identity_cost.py --org entity-cost --build
    PYTHONPATH=$PWD .venv/bin/python bench/entity_identity_cost.py --org entity-cost --run \\
        --out bench/out/entity_identity_cost.json
    PYTHONPATH=$PWD .venv/bin/python bench/entity_identity_cost.py --org entity-cost --erase

Point it only at a ClickHouse you started for it: `--build` writes about 10^7 key rows a
namespace and refuses a ClickHouse that holds another org's memory, or an org that holds
map rows already; `--erase` refuses an org that holds memory or a decision the harness
did not write.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

from scripts.ops.benchmark import percentile
from server.core import namespace_write_marks
from server.core.ch import get_client, query_tag
from server.memory.api.models_entity import EntityHistoryInput
from server.memory.app import identity as identity_app
from server.memory.app.entity_history import handle_entity_history
from server.memory.app.entity_resolution import resolve_entities_for_write
from server.memory.domain.entity_identity import clusters
from server.memory.store import entity_identity as store
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS

DECIDED, PLAIN = "decided", "plain"
LONG_NAMES = 2_000
TOP_N = 500  # the Graph view's `top_n_entities`
BATCH = 50_000  # names built and inserted at a time
WRITE_SIZES = (1, 10, 100)  # new names a measured write maps
ACTOR = "human:bench"  # the actor of every decision the harness writes
_SYLLABLES = [c + v for c in "bdfgklmnprstvz" for v in "aeiou"]


class HarnessError(Exception):
    pass


@dataclass
class Measured:
    """One kind of call: its wall time, what its statements read a call, and the calls
    that answered names as written."""

    name: str
    calls: int
    p50_ms: float
    p99_ms: float
    statements: float
    read_rows: float
    marks: float
    misses: int = 0


@dataclass(frozen=True)
class Names:
    short: list[str]
    long: list[str]

    def joined(self) -> Iterator[tuple[str, str]]:
        """(mention, canonical) of every map row: every tenth short name joins the one
        before it."""
        for i, n in enumerate(self.short):
            yield n, self.short[i - 1] if i % 10 == 9 else n
        for n in self.long:
            yield n, n


def names(count: int) -> Names:
    """`count` short names, two six-letter words, and `LONG_NAMES` file names of about
    200 characters, the same for a count on every run."""
    rng = random.Random(1_000_000)
    side = int(count**0.5) + 1
    words = sorted({"".join(rng.sample(_SYLLABLES, 3)) for _ in range(4 * side)})
    firsts, seconds = words[:side], words[side : 2 * side]
    short = [f"{a} {b}" for a in firsts for b in seconds][:count]
    long = []
    for i in range(LONG_NAMES):
        parts = rng.sample(words, 26)
        long.append(f"services/{'/'.join(parts)}/{words[i % len(words)]}_handler.py")
    return Names(short, long)


def decisions(org: str, namespace: str, short: list[str], count: int) -> list[dict[str, Any]]:
    """`count` decisions over names no other decision names: `same` and `different` of
    two names, `not_entity` of one."""
    picked = iter(random.Random(7).sample(short, min(len(short), 2 * count)))
    now = datetime.now(UTC)
    rows: list[dict[str, Any]] = []
    for i in range(count):
        kind = ("same", "different", "not_entity")[i % 3]
        entity = next(picked)
        other = next(picked) if kind != "not_entity" else ""
        rows += store.decision_rows(
            org=org,
            namespace=namespace,
            decision_id=str(uuid.uuid4()),
            kind=kind,
            entity=entity,
            other=other,
            keep="entity" if kind == "same" else "",
            reason="bench",
            actor=ACTOR,
            source_class="direct",
            decided_at=now,
            version=1,
        )
    return rows


async def _count(ch: Any, sql: str, **params: str) -> int:
    (row,) = await ch.query_all(sql, params=params)
    return int(row["n"])


async def build(ch: Any, org: str, count: int, decision_count: int) -> None:
    # The harness writes millions of rows: only into a store started for it.
    others = await _count(
        ch, "SELECT count() AS n FROM loom.memory WHERE org != {org:String}", org=org
    )
    if others:
        raise HarnessError(
            f"this ClickHouse holds {others} memory rows of other orgs: point the harness"
            " only at a store started for it"
        )
    if await _count(
        ch, f"SELECT count() AS n FROM {store.MAP} WHERE org = {{org:String}}", org=org
    ):
        raise HarnessError(f"{org} holds map rows already: run --erase first")
    built = names(count)
    pairs = list(built.joined())
    for start in range(0, len(pairs), BATCH):
        batch = pairs[start : start + BATCH]
        keys = await asyncio.to_thread(store.key_rows, org, DECIDED, [m for m, _ in batch])
        for namespace in (DECIDED, PLAIN):
            await ch.insert(
                store.KEYS,
                [{**r, "namespace": namespace} for r in keys],
                settings={"async_insert": 0},
            )
            await store.insert_map_rows(
                ch,
                [
                    {"org": org, "namespace": namespace, "mention_text": m, "canonical_text": c}
                    for m, c in batch
                ],
            )
        print(f"built {start + len(batch):,} of {len(pairs):,} names", flush=True)
    await store.insert_decision_rows(ch, decisions(org, DECIDED, built.short, decision_count))


async def _logged(ch: Any, tag: str, table: str = "") -> dict[str, int]:
    """The reads that finished under `tag` (those of `table`, when given), and the rows
    and granules they selected."""
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    rows = await ch.query_all(
        "SELECT count() AS statements, sum(read_rows) AS read_rows,"
        " sum(ProfileEvents['SelectedMarks']) AS marks FROM system.query_log"
        " WHERE position(log_comment, {tag:String}) > 0 AND type = 'QueryFinish'"
        " AND query_kind = 'Select' AND (empty({table:String}) OR has(tables, {table:String}))"
        " AND event_time > now() - INTERVAL 1 DAY",
        params={"tag": tag, "table": table},
    )
    return {k: int(v) for k, v in rows[0].items()}


async def measure(
    ch: Any,
    name: str,
    calls: list[Callable[[], Awaitable[Any]]],
    *,
    missed: Callable[[Any], bool] = lambda _: False,
    before: Callable[[], Awaitable[None]] | None = None,
    table: str = "",
) -> tuple[Measured, list[Any]]:
    """Each call once, timed, under a tag of its own; `before` runs untimed ahead of
    each, outside the tag. Returns what each call answered too."""
    tag = f"bench.entity_identity.{name}.{uuid.uuid4().hex[:8]}"
    took, answers = [], []
    for call in calls:
        if before is not None:
            await before()
        with query_tag(tag):
            started = time.perf_counter()
            answers.append(await call())
            took.append((time.perf_counter() - started) * 1000)
    read = await _logged(ch, tag, table)
    n = len(calls)
    measured = Measured(
        name=name,
        calls=n,
        p50_ms=percentile(took, 0.5),
        p99_ms=percentile(took, 0.99),
        statements=read["statements"] / n,
        read_rows=read["read_rows"] / n,
        marks=read["marks"] / n,
        misses=sum(map(missed, answers)),
    )
    return measured, answers


def algebra(gathered: list[identity_app.EntityIdentity]) -> Measured:
    """`clusters` over the facts each identity's reads gathered, timed alone."""
    took = []
    for found in gathered:
        started = time.perf_counter()
        clusters(found.facts, sorted(found.by_name))
        took.append((time.perf_counter() - started) * 1000)
    return Measured("algebra", len(took), percentile(took, 0.5), percentile(took, 0.99), 0, 0, 0)


async def identity_reads(
    ch: Any, org: str, asked: dict[int, list[list[str]]]
) -> tuple[list[Measured], list[identity_app.EntityIdentity]]:
    """`identity.resolve` of each asked list, in `plain`, in `decided` past the
    read-your-writes window, and in `decided` with its identity key landed."""
    window = settings.ch_read_your_writes_window_s
    landed = [0.0]

    async def in_window() -> None:
        # Landed again before half the window passed: every call reads inside it.
        if time.monotonic() - landed[0] > window / 2:
            await namespace_write_marks.land_identity_key(org, DECIDED, ch=ch)
            landed[0] = time.monotonic()

    async def past_window() -> None:
        await asyncio.sleep(max(0.0, landed[0] + window - time.monotonic()))

    report, gathered = [], []
    for size, lists in asked.items():
        for arm, namespace, before in (
            ("plain", PLAIN, None),
            ("decided", DECIDED, None),
            ("decided_in_window", DECIDED, in_window),
        ):
            if arm == "decided":
                # Past the window the previous size's last arm opened.
                await past_window()
            measured, found = await measure(
                ch,
                f"resolve_{size}_{arm}",
                [
                    partial(identity_app.resolve, org, namespace, a, op="facts.list", ch=ch)
                    for a in lists
                ],
                missed=lambda f: bool(f.degraded),
                before=before,
            )
            report.append(measured)
            gathered += [f for f in found if not f.degraded][:20]
    # The reads measured next run outside the window too.
    await past_window()
    return report, gathered


async def taxonomy_misses(
    ch: Any, org: str, built: Names, calls: int, rng: random.Random
) -> tuple[list[Measured], list[identity_app.EntityIdentity]]:
    """The identity read of a taxonomy miss: its `3 * TOP_N` ranked names, short ones and
    200-character ones."""
    report, gathered = [], []
    for kind, pool in (("short", built.short), ("long", built.long)):
        ranked = [rng.sample(pool, 3 * TOP_N) for _ in range(calls)]
        read = partial(
            identity_app.resolve_stored,
            org,
            DECIDED,
            slice_s=identity_app.SLICE_FRESH_S,
            op="namespace.taxonomy",
            ch=ch,
        )
        measured, found = await measure(
            ch,
            f"taxonomy_miss_{kind}",
            [partial(read, names=r) for r in ranked],
            missed=lambda f: bool(f.degraded),
        )
        report.append(measured)
        gathered += [f for f in found if not f.degraded][:20]
    return report, gathered


async def history_prefixes(ch: Any, org: str, built: Names, calls: int) -> list[Measured]:
    """`entity.history` by prefix, with and without `only: "matches"`: two-character
    prefixes of common words and the start of a path segment every long name holds."""
    words = sorted({n.split()[1] for n in built.short[:1000]})
    prefixes = [words[0][:2], words[len(words) // 2][:2], "handl"]
    asked = prefixes * max(1, calls // len(prefixes))
    report = []
    for only in (None, "matches"):
        inputs = [
            EntityHistoryInput(org=org, namespace=DECIDED, prefix=p, only=only) for p in asked
        ]
        measured, _ = await measure(
            ch,
            "history_prefix_matches" if only else "history_prefix",
            [partial(handle_entity_history, i) for i in inputs],
        )
        report.append(measured)
    return report


async def new_spellings(
    ch: Any, org: str, built: Names, count: int, rng: random.Random
) -> list[str]:
    """`count` spellings of stored names (the second last letter dropped) that `plain`
    maps to nothing: an earlier run mapped the spellings its writes named."""
    drawn = list(dict.fromkeys(n[:-2] + n[-1] for n in rng.sample(built.short, len(built.short))))
    new: list[str] = []
    for start in range(0, len(drawn), count):
        part = drawn[start : start + count]
        mapped = await store.map_rows(ch, org=org, namespace=PLAIN, names=part)
        new += [s for s in part if s not in mapped]
        if len(new) >= count:
            return new[:count]
    raise HarnessError(f"{org} maps every spelling a run writes: run --erase and --build")


async def write_resolutions(
    ch: Any, org: str, built: Names, calls: int, rng: random.Random
) -> list[Measured]:
    """A write's resolution of 1, 10 and 100 new spellings of stored names, in `plain`:
    the rows its key reads select."""
    writes_each = max(5, calls // 10)
    spellings = iter(await new_spellings(ch, org, built, sum(WRITE_SIZES) * writes_each, rng))
    report = []
    for size in WRITE_SIZES:
        writes = [[next(spellings) for _ in range(size)] for _ in range(writes_each)]
        measured, _ = await measure(
            ch,
            f"resolve_write_{size}",
            [partial(resolve_entities_for_write, org, PLAIN, w, ch=ch) for w in writes],
            table=store.KEYS,
        )
        report.append(measured)
    return report


async def run(ch: Any, org: str, count: int, calls: int) -> dict[str, Any]:
    built = names(count)
    rng = random.Random(11)
    (counted,) = await ch.query_all(
        f"SELECT uniqExact(decision_id) AS decisions, groupUniqArray(name) AS names"
        f" FROM {store.DECISIONS} WHERE org = {{org:String}} AND namespace = {{ns:String}}",
        params={"org": org, "ns": DECIDED},
    )
    decided = sorted(map(str, counted["names"]))
    if not decided:
        raise HarnessError(f"{org} holds no decision: run --build first")
    joined = [m for m, c in built.joined() if m != c]
    # Half the names a decision names, half joined ones: every read has rows to find.
    asked = {
        size: [
            rng.sample(decided, (size + 1) // 2) + rng.sample(joined, size // 2)
            for _ in range(calls)
        ]
        for size in (1, 10)
    }
    reads, gathered = await identity_reads(ch, org, asked)
    key_read, _ = await measure(
        ch,
        "identity_key_read",
        [
            partial(
                namespace_write_marks.identity_keys_within,
                org,
                [DECIDED],
                settings.ch_read_your_writes_window_s,
                ch=ch,
            )
        ]
        * calls,
    )
    misses, more = await taxonomy_misses(ch, org, built, calls, rng)
    report = [
        *reads,
        key_read,
        *misses,
        algebra(gathered + more),
        *await history_prefixes(ch, org, built, calls),
        *await write_resolutions(ch, org, built, calls, rng),
    ]
    by_name = {m.name: m for m in report}
    return {
        "names": count + LONG_NAMES,
        "decisions": int(counted["decisions"]),
        "latency_budget_multiplier": settings.latency_budget_multiplier,
        "history_budget_p99_ms": OP_BUDGETS_P99_MS["entity.history"],
        "added_p99_ms": {
            f"resolve_{size}_{arm}": round(
                by_name[f"resolve_{size}_{arm}"].p99_ms - by_name[f"resolve_{size}_plain"].p99_ms,
                2,
            )
            for size in asked
            for arm in ("decided", "decided_in_window")
        },
        # The key rows a write's resolution selects for each new name it maps.
        "write_key_rows_per_name": {
            size: round(by_name[f"resolve_write_{size}"].read_rows / size) for size in WRITE_SIZES
        },
        "measured": [asdict(m) for m in report],
    }


async def erase(ch: Any, org: str) -> None:
    # Only an org the harness built: it writes no memory and decides only as `ACTOR`.
    memory = await _count(
        ch, "SELECT count() AS n FROM loom.memory WHERE org = {org:String}", org=org
    )
    decided = await _count(
        ch,
        f"SELECT count() AS n FROM {store.DECISIONS}"
        " WHERE org = {org:String} AND actor != {actor:String}",
        org=org,
        actor=ACTOR,
    )
    if memory or decided:
        raise HarnessError(
            f"{org} holds {memory} memory rows and {decided} decision rows the harness did"
            " not write: erase it some other way"
        )
    for table in (store.MAP, store.KEYS, store.DECISIONS):
        await ch.execute(
            f"ALTER TABLE {table} DELETE WHERE org = {{org:String}}",
            params={"org": org},
            settings={"mutations_sync": 2},
        )
    await ch.execute(
        f"DELETE FROM {namespace_write_marks.KEYS_TABLE} WHERE key = {{key:String}}",
        params={"key": namespace_write_marks._identity_key(org, DECIDED)},
    )


def _print(result: dict[str, Any]) -> None:
    print(
        f"{result['names']:,} names, {result['decisions']:,} decisions, latency budget"
        f" multiplier {result['latency_budget_multiplier']}"
    )
    for m in result["measured"]:
        print(
            f"{m['name']:<28} p50 {m['p50_ms']:8.2f} ms  p99 {m['p99_ms']:8.2f} ms"
            f"  {m['statements']:6.1f} statements  {m['read_rows']:10,.0f} rows"
            f"  {m['marks']:7.1f} granules  {m['misses']} misses"
        )
    for name, ms in result["added_p99_ms"].items():
        print(f"added p99 {name}: {ms} ms")
    for size, rows in result["write_key_rows_per_name"].items():
        print(f"a write of {size} new names: {rows:,} key rows a name")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--org", required=True)
    parser.add_argument("--names", type=int, default=1_000_000)
    parser.add_argument("--decisions", type=int, default=10_000)
    parser.add_argument("--calls", type=int, default=200)
    parser.add_argument("--build", action="store_true")
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--erase", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if 2 * args.decisions > args.names:
        parser.error("--decisions names two names each: at most half of --names")
    ch = get_client()
    await ch.connect()
    try:
        if args.build:
            await build(ch, args.org, args.names, args.decisions)
        if args.run:
            result = await run(ch, args.org, args.names, args.calls)
            _print(result)
            if args.out:
                args.out.parent.mkdir(parents=True, exist_ok=True)
                args.out.write_text(json.dumps(result, indent=2) + "\n")
        if args.erase:
            await erase(ch, args.org)
    finally:
        await ch.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
