"""`loom.run_intents` statements on clickhouse-local against the production tables: repeated
reports merge into their key, the overlap read returns only other live runs' rows on the
bound keys, a run's own intents read back in its repository, and a user erasure finds
every row a person reported."""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core.datetimes import naive_utc_now_ms
from server.erasure.store import steps_ledgers
from server.tasks.store import run_intents as store
from server.tasks.store import run_state as state_store
from server.tasks.store.rows import RunIntentRow
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.schema_ddl import column_names

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")

ORG, NS = "o", "n"
REPO, MEMBER = "aaaaaaaaaa", "bbbbbbbbbb"


def _intent(run_id: str, path: str, symbol: str = "", kind: str = "path", **over: Any) -> Any:
    now = naive_utc_now_ms()
    row: dict[str, Any] = {
        "org": ORG,
        "repo_id": REPO,
        "path": path,
        "symbol": symbol,
        "namespace": NS,
        "run_id": run_id,
        "source": "edited",
        "kind": kind,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "actor": "human:ana@x.io",
        "source_class": "observed",
        "branch": "main",
        "summary": "",
        "subagent": "",
        "first_seen": now,
        "last_seen": now,
        **over,
    }
    return row


def _state(run_id: str, ns: str = NS, **over: Any) -> dict[str, Any]:
    now = naive_utc_now_ms()
    return {
        "org": ORG,
        "namespace": ns,
        "agent": "a",
        "run_id": run_id,
        "actor": "human:bo@x.io",
        "status": "active",
        "last_activity_at": now,
        "started_at": now - timedelta(minutes=5),
        "updated_at": now,
        "version": 1,
        **over,
    }


async def _kept(tmp_path: Path, *states: dict[str, Any]) -> KeptCH:
    # code_run_links: a user erasure's run ledger step deletes its rows too.
    ch = KeptCH(
        tmp_path, ddl("run_intents"), ddl("run_state"), ddl("run_checks"), ddl("code_run_links")
    )
    if states:
        await ch.insert("loom.run_state", list(states))
    return ch


async def _hits(ch: KeptCH, **over: Any) -> tuple[list[dict[str, Any]], bool]:
    args: dict[str, Any] = {
        "repo_id": REPO,
        "files": [(REPO, "src/a.py")],
        "symbols": [],
        "ns": NS,
        "run_id": "mine",
    }
    args |= over
    return await store.overlap_hits(
        ch, ORG, args.pop("repo_id"), args.pop("files"), args.pop("symbols"), **args
    )


@pytest.mark.asyncio
async def test_every_column_is_written(tmp_path: Path) -> None:
    assert list(store.RUN_INTENT_COLUMNS) == column_names("run_intents")
    assert set(RunIntentRow.__annotations__) == set(store.RUN_INTENT_COLUMNS)
    ch = await _kept(tmp_path)
    await store.insert(ch, [])
    await store.insert(ch, [_intent("r1", "src/a.py")])
    assert len(await store.for_run(ch, ORG, REPO, NS, "r1")) == 1


@pytest.mark.asyncio
async def test_repeated_reports_merge_into_their_key(tmp_path: Path) -> None:
    ch = await _kept(tmp_path)
    # Two days apart: two day partitions, merged by the read's GROUP BY.
    late = naive_utc_now_ms().replace(microsecond=0) - timedelta(hours=1)
    early = late - timedelta(days=2)
    await store.insert(ch, [_intent("r1", "src/a.py", first_seen=late, last_seen=late)])
    await store.insert(ch, [_intent("r1", "src/a.py", first_seen=early, last_seen=early)])
    await store.insert(ch, [_intent("r1", "src/b.py", "pkg.f", "symbol", source="declared")])
    rows = await store.for_run(ch, ORG, REPO, NS, "r1")
    by_path = {r["path"]: r for r in rows}
    assert (by_path["src/a.py"]["seen_first"], by_path["src/a.py"]["seen_last"]) == (early, late)
    assert (by_path["src/b.py"]["symbol"], by_path["src/b.py"]["source"]) == ("pkg.f", "declared")
    # The most recently seen first.
    assert [r["path"] for r in rows] == ["src/b.py", "src/a.py"]
    assert await store.for_run(ch, ORG, MEMBER, NS, "r1") == []


@pytest.mark.asyncio
async def test_a_run_read_with_no_repository_lists_its_rows_in_every_one(tmp_path: Path) -> None:
    ch = await _kept(tmp_path)
    await store.insert(
        ch,
        [
            _intent("r1", "src/a.py"),
            _intent("r1", "svc/use.py", "pkg.f", "radius", repo_id=MEMBER),
            _intent("r2", "src/a.py"),
            _intent("r1", "src/a.py", namespace="other"),
        ],
    )
    rows = await store.for_run(ch, ORG, "", NS, "r1")
    assert sorted((r["repo_id"], r["path"], r["kind"]) for r in rows) == [
        (REPO, "src/a.py", "path"),
        (MEMBER, "svc/use.py", "radius"),
    ]
    assert await store.for_run(ch, ORG, "", NS, "r3") == []


@pytest.mark.asyncio
async def test_one_key_in_two_repositories_reads_as_two(tmp_path: Path) -> None:
    """A run's callers of one name at one path in two members of its group are two
    intents, each with its own repository and times."""
    ch = await _kept(tmp_path)
    late = naive_utc_now_ms().replace(microsecond=0) - timedelta(minutes=5)
    early = late - timedelta(hours=1)
    seen = {REPO: early, MEMBER: late}
    await store.insert(
        ch,
        [
            _intent("r1", "src/util.py", "pkg.f", "radius", repo_id=r, first_seen=t, last_seen=t)
            for r, t in seen.items()
        ],
    )
    rows = await store.for_run(ch, ORG, "", NS, "r1")
    assert [(r["repo_id"], r["seen_first"], r["seen_last"]) for r in rows] == [
        (MEMBER, late, late),
        (REPO, early, early),
    ]


@pytest.mark.asyncio
async def test_two_principals_reports_of_one_key_read_as_one(tmp_path: Path) -> None:
    """A service run's key reported by two principals stays two rows through a merge,
    and both reads answer it once: the earliest first report, the latest last one, and
    the summary seen last."""
    ch = await _kept(tmp_path, _state("mine"), _state("svc"))
    late = naive_utc_now_ms().replace(microsecond=0) - timedelta(minutes=5)
    early = late - timedelta(minutes=30)
    for actor, summary, at in (
        ("human:ben@x.io", "plan B", late),
        ("process:orch", "plan A", early),
    ):
        await store.insert(
            ch,
            [
                _intent(
                    "svc",
                    "src/a.py",
                    source="declared",
                    actor=actor,
                    summary=summary,
                    first_seen=at,
                    last_seen=at,
                )
            ],
        )
    await ch.execute("OPTIMIZE TABLE loom.run_intents FINAL")
    assert len(await ch.query_all("SELECT actor FROM loom.run_intents")) == 2
    (listed,) = await store.for_run(ch, ORG, REPO, NS, "svc")
    assert (listed["path"], listed["seen_first"], listed["seen_last"]) == ("src/a.py", early, late)
    (hit,), cut = await _hits(ch)
    assert not cut
    assert (hit["run_id"], hit["o_summary"], hit["seen_last"]) == ("svc", "plan B", late)


@pytest.mark.asyncio
async def test_the_overlap_read_returns_other_live_runs_on_the_bound_keys(
    tmp_path: Path,
) -> None:
    silent = naive_utc_now_ms() - timedelta(minutes=61)
    ch = await _kept(
        tmp_path,
        _state("mine"),
        _state("live"),
        _state("closed", status="completed"),
        _state("silent", last_activity_at=silent),
        _state("live", ns="other"),
    )
    await store.insert(
        ch,
        [
            _intent("mine", "src/a.py"),
            _intent("live", "src/a.py", summary="rework a"),
            _intent("live", "src/zzz.py"),
            _intent("closed", "src/a.py"),
            _intent("silent", "src/a.py"),
            _intent("live", "src/a.py", namespace="other"),
            _intent("nostate", "src/a.py"),
            _intent("live", "src/a.py", repo_id=MEMBER),
        ],
    )
    rows, cut = await _hits(ch)
    assert not cut
    got = sorted((r["namespace"], r["run_id"], r["repo_id"], r["path"]) for r in rows)
    assert got == [("n", "live", REPO, "src/a.py"), ("other", "live", REPO, "src/a.py")]
    mine = next(r for r in rows if r["namespace"] == NS)
    assert (mine["o_summary"], mine["kind"]) == ("rework a", "path")
    rows, _ = await _hits(ch, files=[(REPO, "src/a.py"), (MEMBER, "src/a.py")])
    assert sorted((r["namespace"], r["repo_id"]) for r in rows) == [
        ("n", REPO),
        ("n", MEMBER),
        ("other", REPO),
    ]


@pytest.mark.asyncio
async def test_a_members_rows_at_the_runs_own_paths_are_neither_read_nor_counted(
    tmp_path: Path,
) -> None:
    """The file statement binds the call's exact (repo_id, path) pairs: a group member's
    file at a path the run changes in its own repository, and the run's repository's file
    at a member's caller path, never meet the call's rows, and newer and enough to fill
    the limit, they leave the call's own file in place and cut nothing."""
    ch = await _kept(tmp_path, _state("mine"), _state("live"))
    await ch.execute(
        f"""
        INSERT INTO loom.run_state (org, namespace, run_id, actor, status, version,
                                    last_activity_at)
        SELECT 'o', 'n', concat('m-', toString(number)), 'human:x', 'active', 1, now64(3)
        FROM numbers({store.OVERLAP_ROWS})
        """
    )
    await ch.execute(
        f"""
        INSERT INTO loom.run_intents
            (org, repo_id, path, symbol, namespace, run_id, source, kind, actor,
             first_seen, last_seen)
        SELECT 'o', if(number % 2 = 0, '{MEMBER}', '{REPO}'),
               if(number % 2 = 0, 'README.md', 'svc/use.py'), '', 'n',
               concat('m-', toString(number)), 'edited', 'path', 'human:x', now64(3), now64(3)
        FROM numbers({store.OVERLAP_ROWS})
        """
    )
    older = naive_utc_now_ms() - timedelta(minutes=10)
    await store.insert(
        ch,
        [
            _intent("live", "README.md", first_seen=older, last_seen=older),
            _intent("live", "svc/use.py", "pkg.f", "radius", repo_id=MEMBER),
        ],
    )
    rows, cut = await _hits(ch, files=[(REPO, "README.md"), (MEMBER, "svc/use.py")])
    assert not cut
    assert sorted((r["run_id"], r["repo_id"], r["path"]) for r in rows) == [
        ("live", REPO, "README.md"),
        ("live", MEMBER, "svc/use.py"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("later_first", [True, False])
async def test_a_keys_summary_is_the_one_written_last(tmp_path: Path, later_first: bool) -> None:
    """A key declared on two days sits in two partitions, which never merge: the read
    answers the later day's summary whichever was inserted first."""
    ch = await _kept(tmp_path, _state("live"))
    late = naive_utc_now_ms().replace(microsecond=0) - timedelta(hours=1)
    early = late - timedelta(days=1)
    rows = [
        _intent("live", "src/a.py", source="declared", summary=text, first_seen=at, last_seen=at)
        for text, at in (("plan B", late), ("plan A", early))
    ]
    for row in rows if later_first else rows[::-1]:
        await store.insert(ch, [row])
    (row,), _ = await _hits(ch)
    assert (row["o_summary"], row["seen_last"]) == ("plan B", late)


@pytest.mark.asyncio
async def test_unresolved_symbols_are_read_by_name(tmp_path: Path) -> None:
    ch = await _kept(tmp_path, _state("mine"), _state("live"))
    await store.insert(
        ch,
        [
            _intent("live", "", "pkg.f", "symbol"),
            _intent("live", "src/f.py", "pkg.f", "symbol"),
            _intent("live", "", "pkg.g", "symbol"),
        ],
    )
    rows, _ = await _hits(ch, files=[], symbols=["pkg.f"])
    assert [(r["path"], r["symbol"]) for r in rows] == [("", "pkg.f")]
    assert (await _hits(ch, files=[], symbols=[]))[0] == []


@pytest.mark.asyncio
async def test_a_members_unresolved_symbols_are_neither_read_nor_counted(tmp_path: Path) -> None:
    """A run's unresolved symbols are in its own repository and meet only there: a group
    member's rows of the same name, newer and enough to fill the limit, leave the run's
    repository's row in place and cut nothing."""
    ch = await _kept(tmp_path, _state("mine"), _state("live"))
    await ch.execute(
        f"""
        INSERT INTO loom.run_state (org, namespace, run_id, actor, status, version,
                                    last_activity_at)
        SELECT 'o', 'n', concat('m-', toString(number)), 'human:x', 'active', 1, now64(3)
        FROM numbers({store.OVERLAP_ROWS})
        """
    )
    await ch.execute(
        f"""
        INSERT INTO loom.run_intents
            (org, repo_id, path, symbol, namespace, run_id, source, kind, actor,
             first_seen, last_seen)
        SELECT 'o', '{MEMBER}', '', 'pkg.f', 'n', concat('m-', toString(number)), 'edited',
               'symbol', 'human:x', now64(3), now64(3)
        FROM numbers({store.OVERLAP_ROWS})
        """
    )
    older = naive_utc_now_ms() - timedelta(minutes=10)
    await store.insert(
        ch, [_intent("live", "", "pkg.f", "symbol", first_seen=older, last_seen=older)]
    )
    rows, cut = await _hits(ch, files=[], symbols=["pkg.f"])
    assert not cut
    assert [(r["run_id"], r["repo_id"]) for r in rows] == [("live", REPO)]


@pytest.mark.asyncio
async def test_a_dropped_day_leaves_the_later_days_row(tmp_path: Path) -> None:
    ch = await _kept(tmp_path)
    late = naive_utc_now_ms().replace(microsecond=0) - timedelta(hours=1)
    early = late - timedelta(days=3)
    await store.insert(ch, [_intent("r1", "src/a.py", first_seen=early, last_seen=early)])
    await store.insert(ch, [_intent("r1", "src/a.py", first_seen=late, last_seen=late)])
    await ch.execute(f"ALTER TABLE loom.run_intents DROP PARTITION {early:%Y%m%d}")
    (row,) = await store.for_run(ch, ORG, REPO, NS, "r1")
    assert (row["seen_first"], row["seen_last"]) == (late, late)


@pytest.mark.asyncio
async def test_finished_runs_on_a_busy_file_never_fill_the_read(tmp_path: Path) -> None:
    ch = await _kept(tmp_path, _state("mine"), _state("live"))
    # 200 finished runs, 30 keys each on one file, all seen after the live run's row.
    await ch.execute(
        """
        INSERT INTO loom.run_state (org, namespace, run_id, actor, status, version)
        SELECT 'o', 'n', concat('done-', toString(number)), 'human:x', 'completed', 1
        FROM numbers(200)
        """
    )
    await ch.execute(
        f"""
        INSERT INTO loom.run_intents
            (org, repo_id, path, symbol, namespace, run_id, source, kind, actor,
             first_seen, last_seen)
        SELECT 'o', '{REPO}', 'src/hot.py', concat('pkg.s', toString(number % 30)), 'n',
               concat('done-', toString(intDiv(number, 30))), 'edited', 'radius', 'human:x',
               now64(3), now64(3)
        FROM numbers(6000)
        """
    )
    older = naive_utc_now_ms() - timedelta(minutes=10)
    await store.insert(ch, [_intent("live", "src/hot.py", first_seen=older, last_seen=older)])
    rows, cut = await _hits(ch, files=[(REPO, "src/hot.py")])
    assert not cut
    assert [(r["run_id"], r["kind"]) for r in rows] == [("live", "path")]


@pytest.mark.asyncio
async def test_a_runs_caller_rows_in_a_group_member_are_read_there(tmp_path: Path) -> None:
    # The run works in REPO; a file of MEMBER calls a symbol it changes.
    ch = await _kept(tmp_path, _state("mine", repo_id=MEMBER), _state("live", repo_id=REPO))
    await store.insert(ch, [_intent("live", "svc/use.py", "pkg.f", "radius", repo_id=MEMBER)])
    rows, _ = await _hits(ch, files=[(MEMBER, "svc/use.py")])
    assert [(r["run_id"], r["repo_id"], r["kind"]) for r in rows] == [("live", MEMBER, "radius")]


@pytest.mark.asyncio
async def test_a_read_past_its_limit_keeps_the_newest_keys_and_says_so(tmp_path: Path) -> None:
    ch = await _kept(tmp_path, _state("mine"), _state("live"))
    await ch.execute(
        f"""
        INSERT INTO loom.run_intents
            (org, repo_id, path, symbol, namespace, run_id, source, kind, actor,
             first_seen, last_seen)
        SELECT 'o', '{REPO}', 'src/hot.py', concat('pkg.s', toString(number)), 'n', 'live',
               'edited', 'radius', 'human:x', now64(3) - toIntervalMillisecond(number),
               now64(3) - toIntervalMillisecond(number)
        FROM numbers({store.OVERLAP_ROWS + 1})
        """
    )
    rows, cut = await _hits(ch, files=[(REPO, "src/hot.py")])
    assert cut
    assert len(rows) == store.OVERLAP_ROWS
    assert f"pkg.s{store.OVERLAP_ROWS}" not in {r["symbol"] for r in rows}
    assert rows[0]["symbol"] == "pkg.s0"


@pytest.mark.asyncio
async def test_a_user_erasure_reaches_a_key_two_principals_reported(tmp_path: Path) -> None:
    """Any writer of the namespace reports a service run's intents. Two principals' reports
    of one key stay two rows through a merge, so the second's user erasure, which finds
    rows by `actor` (the run is filed under no user), leaves none of their summary and
    the first's row whole."""
    ch = await _kept(tmp_path)
    for actor, summary in (("process:orch", "plan"), ("human:ben@x.io", "move ben's export")):
        await store.insert(
            ch,
            [_intent("svc", "src/a.py", source="declared", actor=actor, summary=summary)],
        )
    await ch.execute("OPTIMIZE TABLE loom.run_intents FINAL")
    assert await steps_ledgers.delete_run_ledger_by_user(ORG, "ben", ["ben@x.io"], ch=ch) == 1
    rows = await ch.query_all("SELECT actor, summary FROM loom.run_intents")
    assert rows == [{"actor": "process:orch", "summary": "plan"}]


# ---- the board: contested keys and path counts -----------------------------------------


def _board_state(run_id: str, ns: str = NS, **over: Any) -> dict[str, Any]:
    return _state(run_id, ns, **{"repo_id": REPO, "presence": "off", **over})


async def _contested(
    ch: KeptCH, nss: list[str] | None = None, *, presence_arm: bool = True
) -> tuple[dict[str, set[tuple[str, ...]]], dict[str, set[tuple[str, ...]]], list[str]]:
    paths, symbols, causes = await store.contested(
        ch, ORG, [REPO], nss or [NS], presence_arm=presence_arm
    )

    def keyed(rows: list[dict[str, Any]]) -> dict[str, set[tuple[str, ...]]]:
        return {r["k"]: {tuple(h) for h in r["hits"]} for r in rows}

    return keyed(paths), keyed(symbols), causes


_PARAMS = {"org": ORG, "repo_ids": [REPO], "nss": [NS], "live_s": 3600}


async def _minmax_parts(ch: KeptCH, sql: str) -> tuple[int, int]:
    """The parts the `last_seen` min-max index of `sql`'s plan keeps, of those it
    examines: `EXPLAIN indexes = 1` names it `MinMax` or `Min-Max` by version."""
    plan = [r["explain"] for r in await ch.query_all(f"EXPLAIN indexes = 1 {sql}", _PARAMS)]
    start = next(i for i, line in enumerate(plan) if re.fullmatch(r"\s*Min-?Max", line))
    parts = next(line for line in plan[start:] if "Parts:" in line)
    kept, of = re.search(r"Parts: (\d+)/(\d+)", parts).groups()  # type: ignore[union-attr]
    return int(kept), int(of)


def test_each_contested_statement_holds_the_live_set_itself() -> None:
    """Both statements carry the live set as their own subqueries, never a `WITH`, whose
    reach into a second branch depends on the analyzer, nor a `UNION ALL`; the presence
    arm is only in those built with it."""
    for axis in ("path", "symbol"):
        for arm in (True, False):
            sql = store._contested_sql(axis, arm)
            assert sql.count("FROM loom.run_state FINAL") == 2, "the pairs and their start"
            assert not re.search(r"\bWITH\b", sql) and "UNION" not in sql
            assert ("presence = 'on'" in sql) is arm


@pytest.mark.asyncio
async def test_contested_keys_are_those_two_live_runs_hold(tmp_path: Path) -> None:
    """A file two live runs change is contested, with every live run's row on it; a file
    one run changes is not, nor one a closed run shares; a symbol row is contested by its
    symbol whatever its file."""
    ch = await _kept(
        tmp_path,
        _board_state("r1"),
        _board_state("r2"),
        _board_state("done", status="completed"),
    )
    await store.insert(
        ch,
        [
            _intent("r1", "src/a.py"),
            _intent("r2", "src/a.py"),
            _intent("r1", "src/only.py"),
            _intent("done", "src/only.py"),
            _intent("r1", "", "pkg.f", "symbol"),
            _intent("r2", "", "pkg.f", "symbol"),
        ],
    )
    paths, symbols, causes = await _contested(ch)
    assert paths == {"src/a.py": {("n", "r1", "path", ""), ("n", "r2", "path", "")}}
    assert symbols == {"pkg.f": {("n", "r1", "symbol", ""), ("n", "r2", "symbol", "")}}
    assert causes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("presence", "idle_min", "arm", "contested"),
    [
        ("on", 5, True, True),
        # The presence arm is off under scope `off`.
        ("on", 5, False, False),
        # A run whose person chose no presence never counts outside the call's namespaces.
        ("off", 5, True, False),
        # Silent for over an hour: no longer live.
        ("on", 90, True, False),
    ],
)
async def test_a_run_of_another_namespace_counts_while_it_shows_presence(
    tmp_path: Path, presence: str, idle_min: int, arm: bool, contested: bool
) -> None:
    last = naive_utc_now_ms() - timedelta(minutes=idle_min)
    ch = await _kept(
        tmp_path,
        _board_state("mine"),
        _board_state(
            "theirs",
            "other",
            presence=presence,
            last_activity_at=last,
            started_at=last - timedelta(minutes=5),
        ),
    )
    await store.insert(
        ch, [_intent("mine", "src/a.py"), _intent("theirs", "src/a.py", namespace="other")]
    )
    paths, _, _ = await _contested(ch, presence_arm=arm)
    assert ("src/a.py" in paths) is contested


@pytest.mark.asyncio
async def test_a_large_board_reads_only_the_contested_keys(tmp_path: Path) -> None:
    """3,000 live runs each on its own file and two on one shared file: one key comes
    back, and no day before the oldest live run's start is read."""
    ch = await _kept(tmp_path)
    now = naive_utc_now_ms()
    await ch.execute(
        f"""
        INSERT INTO loom.run_state
            (org, namespace, run_id, actor, repo_id, status, presence, started_at,
             last_activity_at, version)
        SELECT 'o', 'n', concat('r', toString(number)), 'human:x', '{REPO}', 'active', 'off',
               now64(3) - toIntervalMinute(5), now64(3), 1
        FROM numbers(3000)
        """
    )
    await ch.execute(
        f"""
        INSERT INTO loom.run_intents
            (org, repo_id, path, symbol, namespace, run_id, source, kind, actor,
             first_seen, last_seen)
        SELECT 'o', '{REPO}', if(number < 2, 'src/shared.py', concat('src/f', toString(number))),
               '', 'n', concat('r', toString(number)), 'edited', 'path', 'human:x',
               now64(3), now64(3)
        FROM numbers(3000)
        """
    )
    # A row of three days ago on the shared file, in its own day: no live run's row is
    # older than its start, so that day is never read.
    await store.insert(
        ch,
        [
            _intent(
                "r0",
                "src/shared.py",
                first_seen=now - timedelta(days=3),
                last_seen=now - timedelta(days=3),
            )
        ],
    )
    paths, symbols, causes = await _contested(ch)
    assert set(paths) == {"src/shared.py"} and len(paths["src/shared.py"]) == 2
    assert symbols == {} and causes == []
    sql = store._contested_sql("path", True)
    # Today's part and the part of three days ago: the bound keeps today's alone.
    assert await _minmax_parts(ch, sql) == (1, 2)
    unbounded = sql.replace("AND last_seen >=", "AND toDateTime64('2000-01-01', 3) <")
    assert ch.rows_read(sql, _PARAMS) < ch.rows_read(unbounded, _PARAMS), "the old day is read"


@pytest.mark.asyncio
async def test_a_run_begun_weeks_ago_still_meets_a_run_of_today(tmp_path: Path) -> None:
    """The bound is the oldest live start, never the newest start or the last activity:
    a run begun 20 days ago that reported a file then, and has been active since, meets
    a run begun today on that file. A row older than every live run's start is not read:
    a closed run's row of 25 days ago on another file shares no partition kept."""
    now = naive_utc_now_ms()
    long_ago = now - timedelta(days=20)
    ch = await _kept(
        tmp_path,
        _board_state("long", started_at=long_ago - timedelta(minutes=1)),
        _board_state("today"),
        _board_state("done", status="completed"),
    )
    await store.insert(
        ch,
        [
            _intent("long", "src/a.py", first_seen=long_ago, last_seen=long_ago),
            _intent("today", "src/a.py"),
        ],
    )
    older = now - timedelta(days=25)
    await store.insert(ch, [_intent("done", "src/old.py", first_seen=older, last_seen=older)])
    paths, _, _ = await _contested(ch)
    assert paths == {"src/a.py": {("n", "long", "path", ""), ("n", "today", "path", "")}}
    for axis in ("path", "symbol"):
        assert await _minmax_parts(ch, store._contested_sql(axis, True)) == (2, 3)


@pytest.mark.asyncio
async def test_with_no_live_run_the_statements_read_no_part(tmp_path: Path) -> None:
    """No active run in the named repositories: the oldest live start is now, so the
    min-max index keeps no part of the table, where the epoch a plain `min` answers would
    keep them all."""
    ch = await _kept(
        tmp_path,
        _board_state("done", status="completed"),
        _board_state("elsewhere", repo_id=MEMBER),
    )
    # One part a row, each on its own day.
    for days, path, symbol, kind in (
        (0, "src/a.py", "", "path"),
        (3, "", "pkg.f", "symbol"),
        (10, "src/b.py", "", "path"),
    ):
        seen = naive_utc_now_ms() - timedelta(days=days, minutes=5)
        await store.insert(
            ch, [_intent("done", path, symbol, kind, first_seen=seen, last_seen=seen)]
        )
    assert await _contested(ch) == ({}, {}, [])
    for axis in ("path", "symbol"):
        sql = store._contested_sql(axis, True)
        assert await _minmax_parts(ch, sql) == (0, 3)
        epoch = sql.replace("ifNull(minOrNull(started_at), now64(3))", "min(started_at)")
        assert await _minmax_parts(ch, epoch) == (3, 3)


@pytest.mark.asyncio
async def test_a_contested_read_at_its_bound_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three contested files reach the bound of two, and the one contested symbol stays
    whole: each statement has its own bound and its own cause."""
    monkeypatch.setattr(store, "CONTESTED_ROWS", 2)
    ch = await _kept(tmp_path, _board_state("r1"), _board_state("r2"))
    await store.insert(
        ch,
        [_intent(r, p) for r in ("r1", "r2") for p in ("src/a.py", "src/b.py", "src/c.py")]
        + [_intent(r, "", "pkg.f", "symbol") for r in ("r1", "r2")],
    )
    paths, symbols, causes = await _contested(ch)
    assert len(paths) == 2 and set(symbols) == {"pkg.f"}
    assert causes == ["contested_paths_cut"]


@pytest.mark.asyncio
async def test_path_counts_answer_each_runs_files_and_a_sample(tmp_path: Path) -> None:
    """Each run counts its files in its own repository: r2's file in the other listed
    repository, which it reported there too, and r3, not listed, are not counted."""
    ch = await _kept(tmp_path)
    rows = [_intent("r1", f"src/f{i}.py") for i in range(12)]
    rows += [_intent("r1", "", "pkg.f", "symbol"), _intent("r2", "src/a.py")]
    rows += [_intent("r2", "docs/b.md", repo_id=MEMBER), _intent("r3", "src/b.py")]
    rows += [_intent("m1", "docs/c.md", repo_id=MEMBER)]
    await store.insert(ch, rows)
    since = naive_utc_now_ms() - timedelta(hours=1)
    runs = [(NS, "r1", REPO), (NS, "r2", REPO), (NS, "m1", MEMBER)]
    found = await store.path_counts(ch, ORG, runs, since=since)
    by_run = {r["run_id"]: r for r in found}
    assert set(by_run) == {"r1", "r2", "m1"}
    assert by_run["r1"]["n"] == 12 and len(by_run["r1"]["sample"]) == store.PATH_SAMPLE
    assert (by_run["r2"]["n"], by_run["r2"]["sample"]) == (1, ["src/a.py"])
    assert (by_run["m1"]["n"], by_run["m1"]["sample"]) == (1, ["docs/c.md"])


class _SentCH(KeptCH):
    """KeptCH that keeps the last statement read and its params."""

    sent: tuple[str, dict[str, Any]] = ("", {})

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
    ) -> list[Any]:
        self.sent = (sql, dict(params or {}))
        return await super().query_all(sql, params, settings=settings)


@pytest.mark.asyncio
async def test_the_presence_read_uses_the_repository_index(tmp_path: Path) -> None:
    """The org's runs of other namespaces are read through the `repo_id` bloom index; a
    run of an excluded namespace, closed, or with presence off is not answered."""
    ch = _SentCH(tmp_path, ddl("run_state"))
    await ch.insert(
        "loom.run_state",
        [
            _board_state("mine", presence="on"),
            _board_state("theirs", "other", presence="on"),
            _board_state("quiet", "other", presence="off"),
            _board_state("done", "other", presence="on", status="completed"),
            _board_state("elsewhere", "other", presence="on", repo_id=MEMBER),
        ],
    )
    found = await state_store.repo_states(ch, ORG, [REPO], exclude_nss=[NS])
    assert [(r["namespace"], r["run_id"]) for r in found] == [("other", "theirs")]
    sql, params = ch.sent
    plan = await KeptCH.query_all(ch, f"EXPLAIN indexes = 1 {sql}", params)
    assert "repo_id_bloom_idx" in "\n".join(r["explain"] for r in plan)
