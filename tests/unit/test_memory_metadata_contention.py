"""Metadata copies must not restore a value replaced by another replica."""

from __future__ import annotations

from typing import Any

import pytest

from server.core import lease_writes
from server.memory import store as memory_repo
from server.memory.api.models_crud import MemoryVerifyInput
from server.memory.api.models_lock import MemoryLockInput, MemoryUnlockInput
from server.memory.api.ops_crud import memory_update, memory_update_by_id
from server.memory.app import lock, verify
from server.memory.store import rows
from server.memory.store.inserts import insert_memory_versions
from server.memory.store.pg_memory import AdmissionContendedError, ContendedBeforeCommitError
from tests.unit.claims_fake import keys_one_by_one, lease_rows
from tests.unit.test_memory_verify import _row
from tests.unit.test_procedure_contention import _answered


def _one_stripe_of_each_scope(held: set[str], rows_: list[dict[str, Any]]) -> bool:
    """`held` has exactly one refusal stripe of each scope of `rows_`."""
    from server.memory.store import refusals

    return all(len(held & set(g.slots)) == 1 for g in refusals.fence_slots(rows_))


class Replica:
    """Two clients sharing the same versioned table, without replica lag."""

    def __init__(self, table: list[dict[str, Any]]) -> None:
        self.table = table

    @property
    def head(self) -> dict[str, Any]:
        return max(reversed(self.table), key=lambda r: r["version"])

    async def insert(self, table: str, batch: list[dict[str, Any]], **kw: Any) -> None:
        assert table == "loom.memory"
        self.table.extend(batch)

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if "FROM loom.memory_refusals" in sql:
            from server.core.ch import sequential_reads_active

            assert sequential_reads_active()
            return []
        assert "loom.memory" in sql
        assert "select_sequential_consistency = 1" in sql
        heads = {}
        for row in self.table:
            key = rows.identity_key(row)
            if key not in heads or row["version"] >= heads[key]["version"]:
                heads[key] = row
        return [heads[key] for key in params["keys"] if key in heads]


@pytest.fixture
def fenced_store(monkeypatch: pytest.MonkeyPatch, memory_insert_keeper):
    """The existing Keeper fake holds names shared by both clients."""
    monkeypatch.setattr(rows, "next_version", lambda: 300)
    monkeypatch.setattr(verify, "_schedule_mirror", lambda *args, **kw: None)
    return memory_insert_keeper.keys


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["lock", "unlock", "verify", "revoke"])
@pytest.mark.parametrize("moved", [False, "newer", "same_version_value", "same_version_tags"])
async def test_metadata_copy_checks_the_head_under_shared_writer_fence(
    monkeypatch: pytest.MonkeyPatch, fenced_store: set[str], operation: str, moved: bool
) -> None:
    source = _row(lock_mode="no_delete", verified_by="human:reviewer", verified_sha256="old")
    table = [memory_repo.build_memory_version_row(source)]
    reader, writer = Replica(table), Replica(table)
    update = memory_repo.build_memory_version_row(
        source,
        value=source.value if moved == "same_version_tags" else "rejected",
        tags=["revised"] if moved == "same_version_tags" else source.tags,
        version=200 if moved == "newer" else source.version,
    )
    # Two writers whose clocks trail the same head can draw the same version.
    assert rows.version_over(98, drawn=0) == source.version

    async def read(*args: Any, **kw: Any):
        # The read has captured source; the other replica's update returns before
        # the metadata writer builds its copy.
        if moved:
            await insert_memory_versions([update], ch=writer)
        return source

    monkeypatch.setattr(lock, "_head", read)
    monkeypatch.setattr(verify, "_resolve_row", read)
    monkeypatch.setattr(lock, "get_client", lambda: reader)
    monkeypatch.setattr(verify, "get_client", lambda: reader)
    identity = dict(
        org=source.org, namespace=source.namespace, agent=source.agent, memory_key=source.memory_key
    )
    if operation == "lock":
        call = lock.handle_memory_lock(MemoryLockInput(**identity, reason="hold"))
    elif operation == "unlock":
        call = lock.handle_memory_unlock(MemoryUnlockInput(**identity))
    else:
        call = verify.handle_memory_verify(
            MemoryVerifyInput(
                org=source.org,
                memory_id=source.memory_id,
                actor="human:reviewer",
                revoke=operation == "revoke",
            )
        )
    if moved:
        with pytest.raises(AdmissionContendedError):
            await call
        assert reader.head == update
        assert len(table) == 2  # no stale copy even in history
        assert reader.head["value"] == update["value"]
    else:
        await call
        assert len(table) == 2
        expected = dict(
            table[0],
            **{
                k: reader.head[k]
                for k in (
                    "version",
                    "updated_at",
                    "lock_mode",
                    "lock_reason",
                    "lock_until",
                    "locked_by",
                    "locked_at",
                    "verified_by",
                    "verified_at",
                    "verified_sha256",
                    "content_sha256",
                )
            },
        )
        assert reader.head == expected
    assert not fenced_store


@pytest.mark.asyncio
async def test_value_insert_cannot_enter_the_exact_check_insert_window(
    monkeypatch: pytest.MonkeyPatch, memory_insert_keeper: Any
) -> None:
    import asyncio
    import contextvars

    from server.memory.store import write_fence

    source = _row()
    table = [memory_repo.build_memory_version_row(source)]
    first, second = Replica(table), Replica(table)
    copy = memory_repo.build_memory_version_row(source, version=300, lock_mode="read_only")
    update = memory_repo.build_memory_version_row(source, value="rejected", version=200)
    check = write_fence.memory_rows_by_identity_keys

    async def competing_write(keys: Any, **kw: Any):
        assert memory_insert_keeper.keys
        # A separate task and client model another serving process, which shares no
        # context with this one. Both must take the same Keeper name even for a plain
        # value insert.
        other_process = insert_memory_versions([update], ch=second)
        with pytest.raises(lease_writes.FenceUnavailableError):
            await asyncio.create_task(other_process, context=contextvars.Context())
        return await check(keys, **kw)

    monkeypatch.setattr(write_fence, "memory_rows_by_identity_keys", competing_write)
    await insert_memory_versions(
        [copy], ch=first, expected_heads={rows.identity_key(source): source}
    )
    assert first.head == copy
    assert len(table) == 2
    assert not memory_insert_keeper.keys


@pytest.mark.asyncio
async def test_usage_overlay_does_not_refuse_an_unchanged_source(memory_insert_keeper):
    source = _row()
    table = [memory_repo.build_memory_version_row(source)]
    read = source.model_copy(update={"recall_count": 17, "evidence_count": 9})
    copy = memory_repo.build_memory_version_row(read, version=300, lock_mode="read_only")
    await memory_repo.insert_versions_over_heads([copy], [read], ch=Replica(table), exact=True)
    assert table[-1] == copy
    assert not memory_insert_keeper.keys


@pytest.mark.asyncio
async def test_ordinary_writes_wait_for_the_current_holder(monkeypatch, memory_insert_keeper):
    import asyncio

    from server.memory.store import write_fence

    monkeypatch.setattr(write_fence, "_admission_wait_s", lambda: 2.0)
    entered, finish, busy = asyncio.Event(), asyncio.Event(), asyncio.Event()
    take = lease_writes._take

    async def observe_contention(*args, **kw):
        try:
            return await take(*args, **kw)
        except lease_writes.FenceUnavailableError:
            busy.set()
            raise

    monkeypatch.setattr(lease_writes, "_take", observe_contention)
    source = _row()
    table = []

    class PausedInsert(Replica):
        async def insert(self, *args, **kw):
            entered.set()
            await finish.wait()
            await super().insert(*args, **kw)

    first = asyncio.create_task(
        insert_memory_versions(
            [memory_repo.build_memory_version_row(source)], ch=PausedInsert(table)
        )
    )
    await entered.wait()
    followers = [
        asyncio.create_task(
            insert_memory_versions(
                [memory_repo.build_memory_version_row(source, version=200 + n)], ch=Replica(table)
            )
        )
        for n in range(3)
    ]
    await busy.wait()
    finish.set()
    await asyncio.gather(first, *followers)
    assert len(table) == 4
    assert not memory_insert_keeper.keys


@pytest.mark.asyncio
async def test_source_publication_takes_its_source_keys_write_fence(
    memory_insert_keeper: Any,
) -> None:
    """Fails when a promotion on the ClickHouse authority checks its source's head under
    its refusal stripes alone. A value write of the source key, such as a relabel to
    `high`, holds that key's `memory_insert/` fence. The promotion takes it too, so the
    write cannot land between the promotion's head check and its shared send, whichever
    stripes the two take."""
    from server.memory.store import refusals, write_fence

    source = _row()
    head = memory_repo.build_memory_version_row(source)
    key_fence = write_fence.lease_name(rows.identity_key(head))
    async with refusals.source_publication(Replica([head]), source, "k"):
        held = set(memory_insert_keeper.keys)
        assert key_fence in held and len(held) == 4
        assert _one_stripe_of_each_scope(held, [head])
    memory_insert_keeper.seed(key_fence, "a-value-writer")
    with pytest.raises(lease_writes.FenceUnavailableError):
        async with refusals.source_publication(Replica([head]), source, "k"):
            pass


@pytest.mark.asyncio
async def test_source_publication_takes_no_key_fence_under_postgres(
    monkeypatch: pytest.MonkeyPatch, memory_insert_keeper: Any
) -> None:
    """Under Postgres a value writer takes no `memory_insert/` fence, and the promotion's
    locked read of its source head orders it after them. The promotion holds its refusal
    stripes alone when it reads that head, as lease rows."""
    from server.memory.store import pg_memory, refusals

    class HeadRead(Exception):
        """The promotion holds its fences and reads its source's durable head."""

    held: set[str] = set()
    leases = lease_rows(monkeypatch)

    async def heads_by_keys(*args: Any, **kw: Any) -> Any:
        held.update(leases.rows)
        raise HeadRead

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    source = _row()
    head = memory_repo.build_memory_version_row(source)
    with pytest.raises(HeadRead):
        async with refusals.source_publication(Replica([head]), source, "k"):
            pass
    assert len(held) == 3 and _one_stripe_of_each_scope(held, [head])
    assert not memory_insert_keeper.statements


@pytest.mark.parametrize("change", [{"value": "rejected"}, {"tags": ["revised"]}])
def test_postgres_exact_check_distinguishes_equal_version_rows(change):
    from server.memory.store import pg_memory

    source = _row()
    stored = memory_repo.build_memory_version_row(source, **change)
    with pytest.raises(pg_memory.HeadMoved):
        pg_memory.heads_unchanged({rows.identity_key(source): source})(
            rows.identity_key(source), stored
        )


@pytest.mark.asyncio
async def test_uncertain_insert_keeps_every_key_fenced(memory_insert_keeper: Any) -> None:
    from server.memory.store import write_fence

    source = _row()
    batch = [memory_repo.build_memory_version_row(source, memory_key=key) for key in ("a", "b")]
    table: list[dict[str, Any]] = []

    class LostAnswer(Replica):
        async def insert(self, *args: Any, **kw: Any) -> None:
            await super().insert(*args, **kw)
            raise TimeoutError("the insert may have landed")

    with pytest.raises(TimeoutError):
        await insert_memory_versions(batch, ch=LostAnswer(table))
    keys = {write_fence.lease_name(rows.identity_key(row)) for row in batch}
    held = set(memory_insert_keeper.keys)
    assert keys <= held and len(held) == len(keys) + 3
    assert _one_stripe_of_each_scope(held, batch)
    with pytest.raises(lease_writes.FenceUnavailableError):
        await insert_memory_versions(batch[:1], ch=Replica(table))
    assert len(table) == 2


@pytest.mark.asyncio
async def test_unavailable_keeper_refuses_even_a_plain_insert(memory_insert_keeper: Any) -> None:
    from server.core.leases import LeaseUnavailable

    memory_insert_keeper.down = True
    table: list[dict[str, Any]] = []
    with pytest.raises(LeaseUnavailable):
        await insert_memory_versions(
            [memory_repo.build_memory_version_row(_row())], ch=Replica(table)
        )
    assert table == []


@pytest.mark.asyncio
async def test_batch_contention_releases_keys_it_already_took(memory_insert_keeper: Any) -> None:
    from server.memory.store import write_fence

    batch = [memory_repo.build_memory_version_row(_row(), memory_key=key) for key in ("a", "b")]
    busy = write_fence.lease_name(rows.identity_key(batch[1]))
    memory_insert_keeper.seed(busy, "another-writer")
    table: list[dict[str, Any]] = []
    with pytest.raises(lease_writes.FenceUnavailableError):
        await insert_memory_versions(batch, ch=Replica(table))
    assert set(memory_insert_keeper.keys) == {busy}
    assert table == []


@pytest.mark.asyncio
@pytest.mark.parametrize("restore", [False, True])
async def test_supported_batch_reaches_insert_with_live_holders(
    monkeypatch, no_blacklisted_values, restore
):
    """A bulk write or a large restore must reach each insert with live holders."""
    import asyncio
    from types import SimpleNamespace

    from server.core import lease_writes

    elapsed = 0.0
    held = []
    source = _row()
    count, latency = (10_000, 0.06) if restore else (1000, 0.03)
    batch = [memory_repo.build_memory_version_row(source, memory_key=f"k{i}") for i in range(count)]

    async def statements(n):
        """`n` lock statements, one after another; when the first was sent."""
        nonlocal elapsed
        started = elapsed
        for _ in range(n):
            sent = elapsed
            await asyncio.sleep(0)
            elapsed = max(elapsed, sent + latency)
        return started

    def lease(name, acquired, ttl_s):
        taken = SimpleNamespace(
            name=name, acquired=acquired, ttl=ttl_s, released=False, let_expire=lambda: None
        )
        held.append(taken)
        return taken

    async def take(name, *, ttl_s, **kw):
        return lease(name, await statements(2), ttl_s)  # a read and an insert

    async def take_one_of_each(groups, *, ttl_s, fixed=(), **kw):
        # The first key fences and a stripe of each scope: one read and one insert.
        acquired = await statements(2)
        return [lease(name, acquired, ttl_s) for name in [*fixed, *(g.slots[0] for g in groups)]]

    async def release(lease):
        lease.released = True

    def work_left(lease, ttl):
        return lease.acquired + ttl * 0.4 - elapsed

    class TimedInsert(Replica):
        async def insert(self, *args, **kw):
            if restore:
                assert len(args[1]) <= 777
            assert all(work_left(lease, lease.ttl) > 0 for lease in held if not lease.released), (
                "batch admission consumed an earlier holder before the insert"
            )
            await super().insert(*args, **kw)

    monkeypatch.setattr(lease_writes.leases, "take", take)
    monkeypatch.setattr(lease_writes.leases, "take_one_of_each", take_one_of_each)
    keys_one_by_one(monkeypatch)  # the further key fences' waves go to the stubbed take
    monkeypatch.setattr(lease_writes.leases, "release_shielded", release)
    monkeypatch.setattr(lease_writes.leases, "work_left", work_left)
    table = []
    if restore:
        from server.memory.app import snapshot_rows

        monkeypatch.setattr(snapshot_rows.settings, "ch_restore_batch_rows", 777)
        assert not await snapshot_rows.insert_version_rows(batch, ch=TimedInsert(table))
    else:
        await insert_memory_versions(batch, ch=TimedInsert(table))
    assert table == batch
    assert all(lease.released for lease in held)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,advance,wait_s,admitted",
    [
        ("retry", 0.1, 1.0, True),
        ("retry", 2.0, 1.0, False),
        ("take", 0.1, 1.0, True),
        ("take", 2.0, 1.0, False),
        ("take", 2.0, 0.0, True),
    ],
)
async def test_memory_insert_respects_its_admission_deadline(
    monkeypatch, stage, advance, wait_s, admitted
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from server.memory.store import write_fence
    from tests.unit.clock_fake import ManualClock

    clock = ManualClock()
    taken: list[list[str]] = []
    release = AsyncMock()
    client = SimpleNamespace(insert=AsyncMock(), query_all=AsyncMock(return_value=[]))

    async def take_one_of_each(groups, *, fixed=(), **kw):
        taken.append([*fixed, *(g.slots[0] for g in groups)])
        if stage == "retry" and len(taken) == 1:
            return None  # raced another holder: the take holds nothing
        if stage == "take":
            clock.advance(advance)
        return [SimpleNamespace(name=name) for name in taken[-1]]

    async def pause(delay):
        clock.advance(advance)

    monkeypatch.setattr(lease_writes, "time", SimpleNamespace(monotonic=clock.monotonic))
    monkeypatch.setattr(lease_writes.asyncio, "sleep", pause)
    monkeypatch.setattr(lease_writes.leases, "take_one_of_each", take_one_of_each)
    monkeypatch.setattr(lease_writes.leases, "work_left", lambda *args: 24)
    monkeypatch.setattr(lease_writes.leases, "release_shielded", release)
    monkeypatch.setattr(write_fence, "_admission_wait_s", lambda: wait_s)
    row = memory_repo.build_memory_version_row(_row())
    if admitted:
        await insert_memory_versions([row], ch=client)
    else:
        with pytest.raises(lease_writes.FenceUnavailableError):
            await insert_memory_versions([row], ch=client)
    assert client.insert.await_count == int(admitted)
    # Key and consent admission share this deadline: one take holds the key fence and a
    # stripe of each refusal scope.
    assert taken[0][0] == write_fence.lease_name(rows.identity_key(row)) and len(taken[0]) == 4
    assert len(taken) == (2 if stage == "retry" and admitted else 1)
    expected_releases = 4 if stage == "take" or admitted else 0
    assert release.await_count == expected_releases


class Sent(Replica):
    """A client of the shared table that records each statement it sends and whether a
    memory-insert fence was held when it went."""

    def __init__(self, table: list[dict[str, Any]], keeper: Any) -> None:
        super().__init__(table)
        self.keeper = keeper
        self.sent: list[tuple[str, bool]] = []

    async def insert(self, table: str, batch: list[dict[str, Any]], **kw: Any) -> None:
        self.sent.append((f"insert {table}", bool(self.keeper.keys)))
        await super().insert(table, batch, **kw)

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        kind = "refusals" if "FROM loom.memory_refusals" in sql else "head"
        self.sent.append((kind, bool(self.keeper.keys)))
        return await super().query_all(sql, params)

    def fenced(self) -> list[str]:
        """What went under a fence, the refusal checks every memory insert makes aside."""
        return [kind for kind, held in self.sent if held and kind != "refusals"]


class Revising:
    """memory.update_by_id, memory.update and memory.verify on one key, each on its own
    client, under either authority. `between_read_and_insert` runs inside the update,
    after it read the head and drew its version and before its insert;
    `after_verify_read` inside the verify, after it read the head."""

    def __init__(self, source: Any, keeper: Any, authority: str) -> None:
        self.source = source
        self.authority = authority
        self.table = [self.stored(memory_repo.build_memory_version_row(source))]
        self.updater, self.verifier = Sent(self.table, keeper), Sent(self.table, keeper)
        self.documents: list[dict[str, Any]] = []
        self.rechecks = 0
        self.between_read_and_insert: Any = None
        self.after_verify_read: Any = None

    def stored(self, row: dict[str, Any]) -> dict[str, Any]:
        """The row as its authority holds it: Postgres keeps it encoded and sparse."""
        from server.memory.store import pg_memory

        if self.authority != "postgres":
            return row
        return pg_memory.decode_row(pg_memory.sparse_row(pg_memory.encode_row(row)))

    @property
    def head(self) -> dict[str, Any]:
        return Replica(self.table).head

    def read(self) -> Any:
        from server.memory.store.reads import _hydrate

        return _hydrate(self.head)

    async def commit(
        self, batch: Any, *, admission: Any = None, documents: Any = (), **kw: Any
    ) -> Any:
        """The Postgres commit as `pg_memory.commit_versions` makes it: each written key's
        head is rechecked under its row lock, then the rows are stored, and their search
        documents staged for the lanes."""
        from server.memory.store import pg_memory

        for row in batch:
            self.rechecks += 1
            admission.recheck(rows.identity_key(row), self.head)
        stored = [self.stored(dict(row)) for row in batch]
        self.table.extend(stored)
        self.documents.extend(documents)
        return pg_memory.Committed(rows=stored, audits=[], seqs=[], targets=[], deadline=1e12)

    async def publish(self, committed: Any, **kw: Any) -> None:
        return None

    def update(self, value: str) -> Any:
        from server.memory.api.models_crud import MemoryUpdateByIdInput
        from server.memory.app import update

        return update.handle_memory_update_by_id(
            MemoryUpdateByIdInput(org=self.source.org, memory_id=self.source.memory_id, value=value)
        )

    def update_by_key(self, value: str) -> Any:
        from server.memory.api.models_crud import MemoryUpdateInput
        from server.memory.app import update

        return update.handle_memory_update(
            MemoryUpdateInput(
                org=self.source.org,
                namespace=self.source.namespace,
                memory_key=self.source.memory_key,
                value=value,
            )
        )

    def verify(self) -> Any:
        return verify.handle_memory_verify(
            MemoryVerifyInput(
                org=self.source.org, memory_id=self.source.memory_id, actor="human:reviewer"
            )
        )


@pytest.fixture(params=["clickhouse", "postgres"])
def revising(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, memory_insert_keeper: Any
) -> Revising:
    import itertools

    from server.memory.app import conflicts, key_supersession, update
    from server.memory.domain.conflicts import ConflictResult, WriteConfig

    race = Revising(_row(), memory_insert_keeper, request.param)
    versions = itertools.count(300)
    monkeypatch.setattr(rows, "next_version", lambda: next(versions))
    monkeypatch.setattr(verify, "_schedule_mirror", lambda *args, **kw: None)
    monkeypatch.setattr(update, "get_client", lambda: race.updater)
    monkeypatch.setattr(verify, "get_client", lambda: race.verifier)

    async def holders(org: str, memory_id: str, *, strong: bool) -> list[str]:
        return [race.source.namespace]

    async def reach(*args: Any, **kw: Any) -> bool:
        return True

    async def update_read(memory_id: str, **kw: Any) -> Any:
        assert kw["strong"]  # the head feeds a write
        return race.read()

    async def keyed(input: Any, ch: Any) -> list[dict[str, Any]]:
        return [{"memory_id": race.source.memory_id}]

    async def verify_read(input: Any) -> Any:
        head = race.read()
        if race.after_verify_read is not None:
            await race.after_verify_read()
        return head

    async def guard(**kw: Any) -> None:
        # The blacklist guard is the update's first await after it drew its version.
        if race.between_read_and_insert is not None:
            await race.between_read_and_insert()

    async def clear(**kw: Any) -> ConflictResult:
        return ConflictResult(verdict="clear", peers=[])

    async def documents(batch: list[dict[str, Any]], **kw: Any) -> None:
        race.documents.extend(batch)

    async def nothing(*args: Any, **kw: Any) -> None:
        return None

    async def no_config(*args: Any, **kw: Any) -> WriteConfig:
        return WriteConfig()

    monkeypatch.setattr(memory_repo, "namespaces_of_id", holders)
    monkeypatch.setattr("server.auth.authz.row_reach", reach)
    monkeypatch.setattr(memory_repo, "get_by_id", update_read)
    monkeypatch.setattr(update, "live_rows_for_key", keyed)
    monkeypatch.setattr(verify, "_resolve_row", verify_read)
    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", guard)
    monkeypatch.setattr(conflicts, "prefetch_write_config", no_config)
    monkeypatch.setattr(conflicts, "check_on_commit", clear)
    monkeypatch.setattr(memory_repo, "insert_embedding_rows", documents)
    # What follows a landed revision is other tests' subject.
    monkeypatch.setattr(update, "same_key_mark", nothing)
    monkeypatch.setattr(update, "_record_revision", nothing)
    monkeypatch.setattr(key_supersession, "supersede_same_key_rows", nothing)
    monkeypatch.setattr(update, "project_revised_edges", nothing)
    monkeypatch.setattr(update, "project_stated_relations", nothing)
    if race.authority == "postgres":
        from server.memory.store import pg_memory, pg_publish
        from server.settings import settings

        async def generations(org: str) -> dict[tuple[str, str], int]:
            return {}

        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg_memory, "policy_generations", generations)
        monkeypatch.setattr(pg_publish, "commit", race.commit)
        monkeypatch.setattr(pg_publish, "publish", race.publish)
    return race


async def _refused_over_a_moved_head(revising: Revising, update: Any) -> AdmissionContendedError:
    """The error `update` raises when a verify lands between its read and its write,
    once the store shows that the update wrote nothing."""
    revising.between_read_and_insert = revising.verify
    with pytest.raises(AdmissionContendedError) as refused:
        await update("Mon and Wed only.")
    attested = revising.head
    # The verify's row landed, so the table shows a write; the update left none.
    assert len(revising.table) == 2 and attested["verified_by"] == "human:reviewer"
    assert attested["value"] == revising.table[0]["value"]
    assert revising.documents == []
    assert "insert loom.memory" not in revising.updater.fenced()
    assert not revising.updater.keeper.keys
    return refused.value


@pytest.mark.asyncio
async def test_update_is_refused_when_a_verify_lands_between_its_read_and_its_insert(
    revising: Revising,
) -> None:
    """Fails when the update writes without comparing the head it read with the key's
    head: the verify read the old head and drew a later version, so the update answers
    200 and its row sits below a head that holds the old value."""
    await _refused_over_a_moved_head(revising, revising.update)


@pytest.mark.asyncio
async def test_update_by_key_refused_over_a_moved_head_answers_the_retryable_503(
    revising: Revising,
) -> None:
    """Fails when memory.update, which is not idempotent, answers the refusal of a
    revision that stored nothing as a 503 its caller must not send again: a raise site
    of the moved head raises the base class, or the handler leaves the error unmarked."""
    error = await _refused_over_a_moved_head(revising, revising.update_by_key)
    status, body = _answered(error, memory_update)
    assert (status, body["code"], body["category"]) == (503, "ADMISSION_CONTENDED", "capacity")
    assert body["retryable"] is True and body["retry_after_s"] == 1
    assert type(error) is ContendedBeforeCommitError
    assert body["message"] == (
        "the memory or its policy changed during this write"
        if revising.authority == "postgres"
        else "the memory changed while it was read"
    )


@pytest.mark.asyncio
async def test_update_by_id_refused_over_a_moved_head_answers_the_retryable_503(
    revising: Revising,
) -> None:
    """Fails when memory.update_by_id, which is idempotent, stops answering the same
    refusal as a 503 its caller can send again."""
    error = await _refused_over_a_moved_head(revising, revising.update)
    status, body = _answered(error, memory_update_by_id)
    assert (status, body["code"], body["category"]) == (503, "ADMISSION_CONTENDED", "capacity")
    assert body["retryable"] is True and body["retry_after_s"] == 1


@pytest.mark.asyncio
async def test_a_contention_raised_after_the_revision_is_in_is_not_retryable(
    revising: Revising, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when memory.update marks every contention retryable: a follow-up's write
    that loses its head raises the same class with the same message once the revision is
    in, and a call sent again would write the value a second time."""
    from server.memory.app import update

    async def loses_its_head(*args: Any, **kw: Any) -> None:
        raise AdmissionContendedError("the memory changed while it was read")

    monkeypatch.setattr(update, "project_stated_relations", loses_its_head)
    with pytest.raises(AdmissionContendedError) as raised:
        await revising.update_by_key("Mon and Wed only.")
    assert type(raised.value) is AdmissionContendedError
    assert len(revising.table) == 2 and revising.head["value"] == '"Mon and Wed only."'
    status, body = _answered(raised.value, memory_update)
    assert (status, body["code"]) == (503, "ADMISSION_CONTENDED")
    assert body["retryable"] is False


@pytest.mark.asyncio
async def test_verify_is_refused_when_an_update_lands_between_its_read_and_its_insert(
    revising: Revising,
) -> None:
    """The other order of the same race. Fails when the verify's exact check lets its
    copy of the old head in over the update: the attestation would restore the value
    the update replaced."""

    async def update() -> None:
        assert (await revising.update("Mon and Wed only.")).updated

    revising.after_verify_read = update
    with pytest.raises(AdmissionContendedError):
        await revising.verify()
    revised = revising.head
    assert len(revising.table) == 2
    assert revised["value"] == '"Mon and Wed only."' and revised["verified_by"] == ""
    assert [d["version"] for d in revising.documents] == [revised["version"]]
    assert not revising.verifier.keeper.keys


@pytest.mark.asyncio
async def test_update_of_an_idle_key_compares_the_head_once_and_lands(revising: Revising) -> None:
    """Fails when the head comparison refuses a head nobody wrote to, or costs a round
    trip of its own: on ClickHouse the update sends, under the key's fence, the head read
    every memory insert already makes and its insert; under Postgres its commit rechecks
    the head once."""
    out = await revising.update("Mon and Wed only.")
    revised = revising.head
    assert out.updated and out.new_version == revised["version"] == 300
    assert len(revising.table) == 2 and revised["value"] == '"Mon and Wed only."'
    assert [d["version"] for d in revising.documents] == [300]
    if revising.authority == "postgres":
        assert revising.rechecks == 1 and revising.updater.sent == []
    else:
        assert revising.updater.fenced() == ["head", "insert loom.memory"]
        assert [kind for kind, _held in revising.updater.sent].count("head") == 1
    assert not revising.updater.keeper.keys
