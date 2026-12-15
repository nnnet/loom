"""Leases in Postgres mode: every call of `server.core.leases` holds or reads a row of
`loom.leases` (`RowLease`), against `FakeLeaseRows`, which answers the module's statements
as the table would (tests/integration/test_lease_rows_pg.py runs them on Postgres). A
second taker gets a name only after its expiry, and with a larger token; a renewal after a
takeover finds the lease lost; a release by a stale holder deletes nothing; a take whose
answer was lost deletes its row; waves, refusal fences, ordered takes and the holder reads
use rows; the sweep deletes rows an hour past their expiry; a name Postgres cannot store is
refused before any statement, and a statement Postgres refused is not an outage. Only
`keeper_holding` keeps a KeeperMap key there (the workers election is a row), and
ClickHouse-only sends the KeeperMap statements it always sent."""

from __future__ import annotations

import ast
import asyncio
import uuid
from pathlib import Path
from typing import Any

import pytest

from server.core import election_fence, leases, pg
from tests.unit.claims_fake import FakeLeaseRows, FakeLockTable, lease_rows


class _NoClickHouse(FakeLockTable):
    """A ClickHouse client that fails on any lease statement: Postgres mode sends none."""

    def _fail(self, sql: str, params: dict[str, Any] | None = None) -> None:
        raise AssertionError(f"Postgres mode sent a KeeperMap statement: {sql}")


@pytest.fixture
def rows(monkeypatch: pytest.MonkeyPatch) -> FakeLeaseRows:
    return lease_rows(monkeypatch)


@pytest.fixture
def ch() -> _NoClickHouse:
    return _NoClickHouse()


async def test_a_second_taker_gets_the_name_only_after_expiry_with_a_larger_token(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    first = await leases.take("job", ttl_s=60, ch=ch)
    assert isinstance(first, leases.RowLease) and first.held and first.token == 1
    assert rows.holder("job") == first.holder
    with pytest.raises(leases.LeaseBusy) as busy:
        await leases.take("job", ttl_s=60, ch=ch, raise_busy=True)
    assert busy.value.holder == first.holder
    rows.age("job", 61)  # its holder stopped renewing
    second = await leases.take("job", ttl_s=60, ch=ch)
    assert second is not None and second.token is not None and second.token > first.token
    assert rows.holder("job") == second.holder


async def test_a_renewal_after_a_takeover_finds_the_lease_lost(rows: FakeLeaseRows) -> None:
    first = await leases.take("job", ttl_s=60)
    assert first is not None and await first.renew()
    rows.age("job", 61)
    second = await leases.take("job", ttl_s=60, holder=first.holder)
    assert second is not None
    # the same holder name taking again does not revive the old lease's renewals
    assert not await first.renew()


async def test_a_stale_holders_release_deletes_nothing(rows: FakeLeaseRows) -> None:
    first = await leases.take("job", ttl_s=60)
    assert first is not None
    rows.age("job", 61)
    second = await leases.take("job", ttl_s=60, holder=first.holder)
    assert second is not None and second.holder == first.holder
    await first.release()  # the same holder, the older token
    assert rows.token("job") == second.token
    await second.release()
    assert rows.rows == {}


async def test_a_lease_left_to_expire_keeps_its_row_and_a_released_one_sends_once(
    rows: FakeLeaseRows,
) -> None:
    lease = await leases.take("job", ttl_s=60)
    assert lease is not None
    lease.let_expire()
    await lease.release()
    assert "job" in rows.rows and "release" not in rows.sent
    other = await leases.take("other", ttl_s=60)
    assert other is not None
    await other.release()
    await other.release()
    assert rows.sent.count("release") == 1


async def test_a_held_block_is_cancelled_once_its_row_is_taken_over(rows: FakeLeaseRows) -> None:
    """The renewal timing of a KeeperMap lease: a renewal that finds the row replaced ends
    the block with LeaseLost, and the release that follows leaves the new holder's row."""
    with pytest.raises(leases.LeaseLost):
        async with leases.cluster_lease("job", ttl_s=0.6) as lease:
            rows.seed("job", "usurper")
            await asyncio.sleep(5)
    assert lease.token is not None
    assert rows.holder("job") == "usurper" and rows.token("job") == lease.token + 1


async def test_cluster_leases_and_holding_take_rows(rows: FakeLeaseRows, ch: _NoClickHouse) -> None:
    async with leases.cluster_leases(["b", "a"], ttl_s=60, ch=ch) as held:
        assert [lease.name for lease in held] == ["a", "b"]
        assert all(isinstance(lease, leases.RowLease) for lease in held)
        assert rows.rows.keys() == {"a", "b"}
    assert rows.rows == {}
    async with leases.holding("claim", ttl_s=5, ch=ch) as mine:
        assert mine and "claim" in rows.rows
        async with leases.holding("claim", ttl_s=5, ch=ch) as again:
            assert not again
    assert rows.rows == {}


async def test_holding_all_takes_a_wave_in_one_transaction(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    async with leases.holding_all(["c", "a", "b"], ttl_s=5, ch=ch) as mine:
        assert mine and rows.rows.keys() == {"a", "b", "c"}
        tokens = {rows.token(n) for n in "abc"}
        assert len(tokens) == 3  # each row has its own token
    assert rows.rows == {}
    assert rows.sent == ["any_held", "take_wave", "release_wave"]
    rows.seed("b", "other")
    async with leases.holding_all(["a", "b"], ttl_s=5, ch=ch) as mine:
        assert not mine
    assert rows.rows.keys() == {"b"}


async def test_take_free_lands_every_name_or_none(rows: FakeLeaseRows, ch: _NoClickHouse) -> None:
    rows.seed("b", "other", ttl=60, idle_s=61)  # stale: the caller takes key by key
    assert await leases.take_free(["a", "b"], ttl_s=5, ch=ch) is None
    rows.age("b", -61)
    with pytest.raises(leases.LeaseBusy) as busy:
        await leases.take_free(["a", "b"], ttl_s=5, ch=ch)
    assert busy.value.name == "b"
    del rows.rows["b"]
    wave = await leases.take_free(["a", "b"], ttl_s=5, ch=ch)
    assert wave is not None and {lease.name for lease in wave} == {"a", "b"}
    await wave[1].release()  # any lease of a wave releases it all
    assert rows.rows == {}


async def test_a_wave_whose_name_was_taken_since_the_read_holds_nothing(
    rows: FakeLeaseRows, ch: _NoClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = leases._row_wave_tokens

    async def raced(*args: Any) -> dict[str, int]:
        rows.seed("b", "other")  # landed between the read and the insert
        return await real(*args)

    monkeypatch.setattr(leases, "_row_wave_tokens", raced)
    assert await leases.take_free(["a", "b"], ttl_s=5, ch=ch) is None
    assert rows.rows.keys() == {"b"} and "release_wave" not in rows.sent


async def test_a_wave_whose_commit_answer_was_lost_deletes_its_rows(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    rows.lose_answer = True
    with pytest.raises(leases.LeaseUnavailable):
        await leases.take_free(["a", "b"], ttl_s=5, ch=ch)
    assert rows.rows == {} and rows.sent[-1] == "release_wave"


async def test_refusal_fences_take_rows(rows: FakeLeaseRows, ch: _NoClickHouse) -> None:
    group = leases.SlotGroup(gate="gate", slots=("s1", "s2"))
    taken = await leases.take_one_of_each([group], ttl_s=30, fixed=["key"], ch=ch)
    assert taken is not None and rows.rows.keys() & {"s1", "s2"} and "key" in rows.rows
    await leases._release_held(taken)
    assert rows.rows == {}
    rows.seed("gate", "deletion")
    with pytest.raises(leases.Gated):
        await leases.take_one_of_each([group], ttl_s=30, ch=ch)
    ordered = await leases.take_ordered(["x", group, "y"], ttl_s=30, wait_s=1.0, ch=ch)
    assert {lease.name for lease in ordered} >= {"x", "y"}
    assert all(isinstance(lease, leases.RowLease) for lease in ordered)
    await leases._release_held(ordered)
    assert rows.rows.keys() == {"gate"}


async def test_an_ordered_take_waits_for_a_name_left_to_expire(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    rows.seed("x", "dead", ttl=600, idle_s=300)  # idle past its block deadline, not stale
    with pytest.raises(leases.LeaseLeftToExpire) as left:
        await leases.take_ordered(["x"], ttl_s=30, wait_s=1.0, ch=ch)
    assert left.value.name == "x" and 290 < left.value.until_s <= 300


async def test_a_take_that_asks_may_take_over_replaces_only_the_row_it_read(
    rows: FakeLeaseRows,
) -> None:
    asked: list[str] = []

    async def stopped(holder: str) -> bool:
        asked.append(holder)
        return holder == "dead"

    rows.seed("lock", "alive", ttl=60, idle_s=61)
    assert await leases.take("lock", ttl_s=60, may_take_over=stopped) is None
    assert rows.holder("lock") == "alive" and asked == ["alive"]
    assert "takeover" not in rows.sent
    rows.seed("lock", "dead", ttl=60, idle_s=61)
    lease = await leases.take("lock", ttl_s=60, may_take_over=stopped)
    assert lease is not None and rows.holder("lock") == lease.holder
    assert lease.token == rows.token("lock")
    await lease.release()
    lease = await leases.take("lock", ttl_s=60, may_take_over=stopped)  # a free name
    assert lease is not None and rows.sent[-2:] == ["state", "insert"]
    seen: list[str] = []
    assert await leases.take("lock", ttl_s=60, may_take_over=stopped, on_wait=seen.append) is None
    assert seen == [lease.holder]  # a live row is never asked about


@pytest.mark.parametrize("meanwhile", ["replaced", "renewed"])
async def test_a_takeover_finds_nothing_once_the_row_it_read_changed(
    rows: FakeLeaseRows, meanwhile: str
) -> None:
    """While `may_take_over` is asked, another take replaces the expired row with one
    that is also expired, or its holder renews it: the takeover matches neither."""

    async def stopped(holder: str) -> bool:
        if meanwhile == "replaced":
            rows.seed("lock", "other", ttl=60, idle_s=61)
        else:
            rows.age("lock", -61)
        return True

    rows.seed("lock", "dead", ttl=60, idle_s=61)
    assert await leases.take("lock", ttl_s=60, may_take_over=stopped) is None
    assert rows.holder("lock") == ("other" if meanwhile == "replaced" else "dead")
    assert rows.sent == ["state", "takeover"]


async def test_a_name_postgres_cannot_store_is_refused_before_any_statement(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    """A claim name can carry a caller's text (a source's URI): a NUL character or a lone
    surrogate is refused as the caller's error, not answered as an outage to retry."""
    from server.core.errors import ValidationError

    for name in ("knowledge-source:o:ns:a\x00b", "knowledge-source:o:ns:\udc80"):
        with pytest.raises(ValidationError):
            await leases.take(name, ttl_s=60, ch=ch)
        with pytest.raises(ValidationError):
            async with leases.holding(name, ttl_s=5, ch=ch):
                pytest.fail("held a name Postgres cannot store")
        with pytest.raises(ValidationError):
            await leases.take_free(["a", name], ttl_s=5, ch=ch)
        with pytest.raises(ValidationError):
            await leases.take_one_of_each([], ttl_s=5, fixed=[name], ch=ch)
        with pytest.raises(ValidationError):
            await leases.held_by(name, "me", ch=ch)
        with pytest.raises(ValidationError):
            await leases.holder_row(name, ch=ch)
        with pytest.raises(ValidationError):
            await leases.release_as(name, "me", ch=ch)
    assert rows.sent == [] and rows.rows == {}


async def test_a_statement_postgres_refused_is_not_an_outage(
    rows: FakeLeaseRows, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A data error fails alike on a retry: it goes up as Postgres's refusal."""

    class _Refusal(Exception):
        sqlstate = "22021"

    async def refused(sql: str, *args: Any) -> Any:
        raise pg.PostgresRefusedError(_Refusal())

    monkeypatch.setattr("server.core.leases.pg.fetchrow", refused)
    with pytest.raises(pg.PostgresRefusedError):
        await leases.take("job", ttl_s=60)
    with pytest.raises(pg.PostgresRefusedError):
        await leases.take_free(["a", "b"], ttl_s=5)


async def test_a_lease_postgres_did_not_answer_answers_as_postgres_does(
    rows: FakeLeaseRows,
) -> None:
    rows.lose_answer = True
    with pytest.raises(leases.PostgresLeaseUnavailable) as lost:
        await leases.take("job", ttl_s=60)
    assert lost.value.code == "POSTGRES_UNAVAILABLE" and lost.value.status_code == 503


async def test_a_take_whose_answer_was_lost_deletes_the_row_it_wrote(rows: FakeLeaseRows) -> None:
    rows.lose_answer = True
    with pytest.raises(leases.LeaseUnavailable):
        await leases.take("job", ttl_s=60)
    assert rows.sent == ["take", "release"] and rows.rows == {}


async def test_a_refused_take_sends_no_release(rows: FakeLeaseRows) -> None:
    first = await leases.take("job", ttl_s=60)
    assert first is not None
    assert await leases.take("job", ttl_s=60) is None
    assert rows.sent == ["take", "take"]


async def test_the_holder_reads_see_the_row_until_its_expiry(
    rows: FakeLeaseRows, ch: _NoClickHouse
) -> None:
    lease = await leases.take("job", ttl_s=60, holder="me", ch=ch)
    assert lease is not None
    assert await leases.held_by("job", "me", ch=ch)
    assert not await leases.held_by("job", "other", ch=ch)
    assert await leases.has_live_holder("job", ch=ch)
    assert await leases.any_live(["nope", "job"], ch=ch) == "job"
    found = await leases.holder_row("job", ch=ch)
    assert found is not None and found.holder == "me" and not found.stale
    rows.age("job", 61)
    assert not await leases.held_by("job", "me", ch=ch)
    assert not await leases.has_live_holder("job", ch=ch)
    assert await leases.any_live(["job"], ch=ch) is None
    found = await leases.holder_row("job", ch=ch)
    assert found is not None and found.stale
    await leases.release_as("job", "other", ch=ch)
    assert "job" in rows.rows
    await leases.release_as("job", "me", ch=ch)
    assert rows.rows == {} and await leases.holder_row("job", ch=ch) is None


async def test_keeper_holding_holds_the_keeper_key_in_postgres_mode(rows: FakeLeaseRows) -> None:
    keys = FakeLockTable()
    async with leases.keeper_holding("storage_authority", ttl_s=60, ch=keys) as held:
        assert held and keys.holder("storage_authority") is not None
        async with leases.keeper_holding("storage_authority", ttl_s=60, ch=keys) as again:
            assert not again
    assert keys.keys == {} and rows.sent == []


async def test_the_supervisor_lease_is_read_from_its_row_in_postgres_mode(
    rows: FakeLeaseRows, ch: _NoClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The workers election is a row of `loom.leases` in Postgres mode
    (`server.workers.leader.RowElection`): each beat's holder read sends ROW_HOLDER."""
    from server.workers import leader

    monkeypatch.setattr(leader, "_holder_read", None)
    await leader.read_holder(ch)
    assert leader.holder_live() is False
    rows.seed(leader.LEASE_NAME, "supervisor")
    await leader.read_holder(ch)
    assert leader.holder_live() is True and rows.sent == ["holder", "holder"]


async def test_the_sweep_deletes_rows_an_hour_past_their_expiry(rows: FakeLeaseRows) -> None:
    keys = FakeLockTable()
    for name in ("live", "recent", "dead"):
        assert await leases.take(name, ttl_s=60) is not None
    rows.age("recent", 61)
    rows.age("dead", 60 + 3601)
    with election_fence.bound(election_fence.UNFENCED):  # `on` mode's term
        assert await leases.sweep_dead_keys(keys) == len(leases.DEAD_KEYS) + 1
    assert rows.rows.keys() == {"live", "recent"}


async def test_the_sweep_deletes_only_in_the_elections_current_term(
    rows: FakeLeaseRows,
) -> None:
    """The sweep is leader-only: it carries the term its pass started in, and a term with
    no token or an older one than the election's row deletes nothing."""
    election = await leases.take(election_fence.ELECTION, ttl_s=60)
    assert election is not None and election.token is not None
    assert await leases.take("dead", ttl_s=60) is not None
    rows.age("dead", 60 + 3601)
    for term in (election_fence.NO_TERM, election_fence.Term(election.token - 1)):
        with election_fence.bound(term):
            await leases.sweep_dead_keys(FakeLockTable())
        assert "dead" in rows.rows
    with election_fence.bound(election_fence.Term(election.token)):
        await leases.sweep_dead_keys(FakeLockTable())
    assert "dead" not in rows.rows


async def test_clickhouse_only_sends_the_keeper_statements(
    monkeypatch: pytest.MonkeyPatch, lease_row_table: FakeLeaseRows
) -> None:
    """The KeeperMap statements ClickHouse-only always sent, and no Postgres call."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    ch = FakeLockTable()
    lease = await leases.take("job", ttl_s=60, ch=ch, holder="me")
    assert lease is not None and type(lease) is leases.Lease and lease.token is None
    async with leases.holding("claim", ttl_s=5, ch=ch) as mine:
        assert mine
    async with leases.holding_all(["w1", "w2"], ttl_s=5, ch=ch) as mine:
        assert mine
    assert await leases.held_by("job", "me", ch=ch)
    assert await leases.any_live(["job"], ch=ch) == "job"
    found = await leases.holder_row("job", ch=ch)
    assert found is not None and found.holder == "me"
    await leases.release_as("job", "me", ch=ch)
    group = leases.SlotGroup(gate="gate", slots=("s1",))
    taken = await leases.take_one_of_each([group], ttl_s=30, ch=ch)
    assert taken is not None
    await leases._release_held(taken)
    await lease.release()
    assert await leases.sweep_dead_keys(ch) == len(leases.DEAD_KEYS)
    assert ch.sql == [
        leases.LOCK_HOLDER,  # take
        leases.LOCK_INSERT,
        leases.LOCK_HOLDER,  # holding
        leases.LOCK_INSERT,
        leases.LOCK_RELEASE,
        leases.LOCK_ANY_HELD,  # holding_all's wave
        leases.LOCK_INSERT_WAVE,
        leases.LOCK_RELEASE_WAVE,
        leases.LOCK_HOLDER,  # held_by
        leases.LOCK_ANY_HELD,  # any_live
        leases.LOCK_HOLDER,  # holder_row
        leases.LOCK_RELEASE,  # release_as
        leases.LOCK_HELD,  # take_one_of_each
        leases.LOCK_INSERT_WAVE,
        leases.LOCK_RELEASE_WAVE,
        leases.LOCK_RELEASE,  # the first lease, released as its holder: gone already
        *leases.DEAD_KEYS.values(),
    ]
    assert lease_row_table.sent == []


async def test_forget_rows_after_restore_empties_the_table_and_moves_the_sequence(
    rows: FakeLeaseRows,
) -> None:
    rows.seed("job", "before the restore")
    await leases.forget_rows_after_restore()
    assert rows.rows == {} and rows.sent == ["forget", "tokens_past_restore"]


async def test_a_row_wave_rolls_back_unless_every_name_landed(rows: FakeLeaseRows) -> None:
    """`_row_wave_tokens` sends the names sorted and rolls the transaction back when fewer
    rows came back than names were sent."""
    tokens = await leases._row_wave_tokens(["b", "a"], "me", uuid.uuid4(), 5.0)
    assert tokens == {"a": rows.token("a"), "b": rows.token("b")}
    rows.seed("y", "other")
    with pytest.raises(leases._WaveHeld):
        await leases._row_wave_tokens(["z", "y", "x"], "me", uuid.uuid4(), 5.0)
    assert rows.waves == [["a", "b"], ["x", "y", "z"]]
    assert rows.rows.keys() == {"a", "b", "y"}


# The modules that address a lease table themselves instead of through
# `server.core.leases`, each a KeeperMap key in both modes or no lease at all.
_DIRECT_USERS = {
    "server/boot.py": "the boot's check that the KeeperMap table exists",
    "server/cli/cell_prepare.py": "the cell probe's nonce, written by the prepare",
    "server/cli/cell_restore_stores.py": "the restore's read of the cell probe's nonce",
    "server/cli/doctor.py": "the doctor's check that the KeeperMap table exists",
    "server/core/cell_probe.py": "the cell probe's nonce",
    "server/core/election_fence.py": "the leader-only writes read the election's row",
    "server/core/schema/migrate.py": "the migrator's report names its lock table",
    "server/core/schema/migrate_lease.py": "the boot migrator's key, and under ClickHouse-only "
    "the supervisor's",
    "server/erasure/store/steps_pg.py": "the erasure census classifies loom.leases",
    "server/knowledge/store/mirror_latch.py": "the document mirror's latch",
    "server/observability/problems.py": "a problem's text names the KeeperMap table",
    "server/workers/leader.py": "the election's error names its table",
}


def _addresses_a_lease_table(tree: ast.Module) -> bool:
    docstrings = {
        id(n.value)
        for n in ast.walk(tree)
        if isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) not in docstrings and (
                "_migration_lock" in node.value or "loom.leases" in node.value
            ):
                return True
        elif isinstance(node, ast.ImportFrom) and node.module == "server.core.leases":
            if any(a.name.startswith(("LOCK_", "ROW_")) for a in node.names):
                return True
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id == "leases" and node.attr.startswith(("LOCK_", "ROW_")):
                return True
    return False


def test_only_the_listed_modules_address_a_lease_table_directly() -> None:
    """A module that sent its own statements to the KeeperMap table would hold a key in
    Postgres mode, beside the `loom.leases` row of the same name every other caller holds."""
    root = Path(__file__).resolve().parents[2]
    users = {
        path.relative_to(root).as_posix()
        for path in (root / "server").rglob("*.py")
        if path.name != "leases.py" and _addresses_a_lease_table(ast.parse(path.read_text()))
    }
    assert users == set(_DIRECT_USERS)
