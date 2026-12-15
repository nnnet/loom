"""Stateful deployment-store model; real CH sessions and Keeper need native proof."""

from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import asynccontextmanager

from server.core.ch import PROOF_SLOTS
from server.core.pg import LATCH_PROOF_CONNECTIONS
from server.knowledge.store import mirror_latch

A = "11111111-1111-4111-8111-111111111111"
B = "22222222-2222-4222-8222-222222222222"


class KeeperWorld:
    def __init__(self, *, enabled=False, visible=False, slots=PROOF_SLOTS):
        self.enabled = enabled
        self.visible = {A: visible, B: visible}
        self.clients = {A: 101, B: 202}
        self.leases = {}
        self.calls = []
        self.counts = Counter()
        self.routes = {}
        self.fault = ""
        # The statement after which backend A's Keeper client is replaced: `head`,
        # `barrier`, `ordered` or `release`.
        self.keeper_replaced_after = ""
        self.sessions = 0
        self.detached_stores = set()
        # What the real client keeps for the proofs its requests share, and its gate.
        self.proof_waiting = {}
        self.proof_tasks = set()
        self.kept_answers = {}
        self.slots = asyncio.Semaphore(slots)
        self.running = self.peak = 0
        # The Postgres half (`pg_mirror_latch.read` and `ensure`): the same latch, behind
        # the process's proof connection.
        self.pg_calls = []
        self.pg_places = asyncio.Semaphore(LATCH_PROOF_CONNECTIONS)

    def coordination_refused(self):
        return False

    @asynccontextmanager
    async def coordination_session(self, *, stage=None):
        self.sessions += 1
        # The real client names each part of the entry as it begins, and waits for one
        # of its proof slots between `gate` and `channel`. It sends no statement.
        self.report(stage, "gate")
        await self.slots.acquire()
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            self.report(stage, "channel")
            yield
        finally:
            self.running -= 1
            self.slots.release()

    @asynccontextmanager
    async def pg_place(self, stage):
        stage("gate")
        async with self.pg_places:
            self.running += 1
            self.peak = max(self.peak, self.running)
            try:
                stage("channel")
                yield
            finally:
                self.running -= 1

    async def pg_read(self, *, stage):
        async with self.pg_place(stage):
            stage("read")
            # What the statement read; its answer is on its way while `pg_statement` runs.
            latched = self.enabled
            await self.pg_statement("read")
            return latched

    async def pg_ensure(self, *, stage):
        async with self.pg_place(stage):
            stage("set")
            await self.pg_statement("set")
            self.enabled = True
            stage("commit")
            await self.pg_statement("commit")

    async def pg_statement(self, name):
        """A test's seam: the time a Postgres statement takes, or its failure."""
        self.pg_calls.append(name)

    def report(self, stage, name):
        if stage is not None:
            stage(name)
        self.entering(name)

    def entering(self, name):
        """A test's seam: the time a part of the entry takes, or its failure."""

    def route(self, stage):
        self.calls.append(stage)
        self.counts[stage] += 1
        return self.routes.get((stage, self.counts[stage]), A)

    def answered(self, stage):
        if stage == self.keeper_replaced_after:
            self.clients[A] += 1

    def engines(self, database):
        engines = [
            (
                "knowledge_mirror_latch",
                f"KeeperMap('/{database}/knowledge_mirror_latch') PRIMARY KEY id",
            ),
            ("_migration_lock", f"KeeperMap('/{database}/migration_lock') PRIMARY KEY name"),
        ]
        if self.fault == "wrong_engine":
            engines[0] = ("knowledge_mirror_latch", "MergeTree")
        elif self.fault == "wrong_ensemble":
            engines[0] = (
                "knowledge_mirror_latch",
                "KeeperMap('auxiliary:/loom/knowledge_mirror_latch') PRIMARY KEY id",
            )
        elif self.fault == "wrong_primary_key":
            engines[0] = (
                "knowledge_mirror_latch",
                f"KeeperMap('/{database}/knowledge_mirror_latch') PRIMARY KEY set_at",
            )
        return engines

    def keeper(self, backend):
        if self.fault == "missing_keeper":
            return []
        return [(self.clients[backend], int(self.fault == "expired_keeper"), 1)]

    def holders(self, params):
        lease = self.leases.get(params["name"])
        return [lease] if lease else []

    async def query_one(self, sql, params=None):
        # The proof's three reads, told apart by the module's own statements.
        if sql == mirror_latch._HEAD:
            assert isinstance(params, dict) and set(params) == {"database"}
            database = params["database"]
            assert isinstance(database, str) and database
            backend = self.route("head")
            if self.fault == "latch_backend_error":
                raise RuntimeError("private backend details")
            row = {
                "server_id": backend,
                "engines": self.engines(database),
                "clients": self.keeper(backend),
                "enabled": int(self.visible[backend]),
            }
        elif sql == mirror_latch._ORDERED:
            backend = self.route("ordered")
            row = {
                "server_id": backend,
                "enabled": int(self.visible[backend]),
                "holders": self.holders(params),
            }
        elif sql == mirror_latch._TAIL:
            backend = self.route("tail")
            row = {
                "server_id": backend,
                "holders": self.holders(params),
                "clients": self.keeper(backend),
            }
        else:
            raise AssertionError(sql)
        self.answered(self.calls[-1])
        return row

    async def execute(self, sql, params=None):
        if sql.startswith("INSERT INTO loom._migration_lock"):
            backend = self.route("barrier")
            assert "async_insert = 0" in sql and "keeper_map_strict_mode = 1" in sql
            assert "toString(serverUUID())" in sql and "{commit:String}" not in sql
            if self.fault == "foreign_duplicate":
                self.leases[params["name"]] = ("foreign-holder", 1, backend)
                raise RuntimeError("Node exists")
            assert params["name"] not in self.leases
            self.leases[params["name"]] = (
                params["me"],
                int(self.fault != "expired_nonce"),
                backend,
            )
            self.visible[backend] = self.enabled
            self.answered("barrier")
            if self.fault == "ambiguous_write":
                raise RuntimeError("response lost after commit")
            if self.fault == "cancelled_write":
                raise asyncio.CancelledError()
            return
        if sql.startswith("ALTER TABLE loom._migration_lock DELETE"):
            self.route("release")
            assert "holder = {me:String}" in sql and "name = {name:String}" in sql
            if self.fault == "cleanup_error":
                raise RuntimeError("cleanup unavailable")
            current = self.leases.get(params["name"])
            if current and current[0] == params["me"]:
                del self.leases[params["name"]]
            self.answered("release")
            return
        if sql.startswith("INSERT INTO loom.knowledge_mirror_latch"):
            backend = self.route("set")
            if "throwIf(toString(serverUUID()) != {backend:String}" in sql:
                if backend != params["backend"]:
                    raise RuntimeError("Session protection writer changed")
            if backend in self.detached_stores:
                self.visible[backend] = True
                return
            existed = self.enabled
            self.enabled = self.visible[backend] = True
            if existed or self.fault == "racing_set":
                raise RuntimeError("Node exists")
            return
        raise AssertionError(sql)


def one_proof_a_request(monkeypatch):
    """A request refused by a proof that reached no decision, or distrusted what it read,
    takes that answer without the one more proof it is due: a test of what one proof
    does then sees one proof's statements, log line and timings."""
    real, refused = mirror_latch._answer, {}

    async def answer(ch, proof, arrived):
        request = asyncio.current_task()
        if request in refused:
            return refused.pop(request)
        outcome = await real(ch, proof, arrived)
        if outcome in ("unreadable", "unavailable"):
            refused[request] = outcome
        return outcome

    monkeypatch.setattr(mirror_latch, "_answer", answer)
