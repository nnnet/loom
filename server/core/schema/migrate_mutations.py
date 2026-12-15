"""The mutation a migration statement started, found in system.mutations so a rerun
waits on it instead of issuing the statement again.

A statement that starts a mutation on a loom table goes out without waiting for it
(`mutations_sync = 0`, `lightweight_deletes_sync = 0`). Before issuing it, the runner
looks in system.mutations for a mutation that is not done and whose command is the
whole statement, left by a run that timed out or was killed: a failed one stops the
file, a running one is waited on. Otherwise the statement is issued, its new mutation
is the one whose command the statement holds (the server may leave out commands that
do not mutate), and the runner polls until it is done before the next statement. On a
table that is not replicated the read right after the statement is final; on a
replicated or shared one the runner looks a few times, and reads once more before the
file is recorded. Every system.mutations read goes to every replica of
`LOOM_CH_CLUSTER` where the server knows that cluster; at level 3 a replica that does
not answer is left out, at level 2 it fails the read, which is retried until the
deadline. docs/development/migrations.md has the operator's side.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from server.core.ch_errors import error_code, no_answer
from server.core.ch_names import database, qualify
from server.core.schema.table_rebuild import table_row

# Seconds after a statement on a replicated or shared table when the runner looks for its
# mutation; finish() reads once more _GRACE after the last statement that showed none.
# not a setting: visibility lag, not a wait an operator tunes
_LOOKS = (0.0, 0.25, 0.75, 1.75)
_GRACE = 2.0  # not a setting: as above
_CLUSTER_DOESNT_EXIST = 701

_MUTATIONS_SQL = (
    "SELECT mutation_id, command, is_done, latest_fail_reason, parts_to_do FROM {source} "
    "WHERE database = {{db:String}} AND table = {{table:String}}"
)


class MutationError(RuntimeError):
    """A mutation a migration started failed, vanished or outlived the wait."""


def _squeezed(text: str) -> str:
    """`text` with every whitespace character removed: the formatter and
    system.mutations.command space one statement differently."""
    return "".join(text.split())


def matches(command: str, formatted: str) -> bool:
    """Whether a system.mutations command is the formatted statement's. A
    `DELETE FROM` runs as `UPDATE _row_exists = 0 WHERE <predicate>`, so the command
    must be exactly that; any other statement holds its command."""
    if formatted.upper().startswith("DELETE FROM "):
        _, sep, predicate = formatted.partition(" WHERE ")
        expected = f"(UPDATE _row_exists = 0 WHERE {predicate})"
        return bool(sep) and _squeezed(command) == _squeezed(expected)
    return _squeezed(command) in _squeezed(formatted)


def is_whole(command: str, formatted: str) -> bool:
    """Whether a system.mutations command is the whole formatted statement after its
    `ALTER TABLE <db>.<table>` head, the check before issuing it. A command that is
    only part of the statement may be an earlier, shorter version of it, so the
    statement is issued again. The server may store one command without parentheses."""
    if formatted.upper().startswith("DELETE FROM "):
        return matches(command, formatted)
    after_head = _squeezed(formatted.split(" ", 3)[3])
    return after_head in (_squeezed(command), f"({_squeezed(command)})")


@dataclass
class _Listed:
    """One mutation as the answering replicas list it: `failed` (detail: the reason)
    where one lists it not done with a fail reason, `running` (detail: parts to do)
    where one lists it not done, else `done`."""

    command: str
    state: str = "done"
    detail: str = ""


@dataclass
class _Unmatched:
    """A statement that showed no mutation within the looks, checked once more
    before the file is recorded."""

    index: int
    table: str
    formatted: str
    before: set[str]
    started: float


class FileMutations:
    """The mutating statements of one file run. Waiting stops `wait_s` after the
    file's first wait. `level` is the run's wait level: 3 judges a mutation on the
    replicas that answer, 2 on every replica."""

    def __init__(self, ch: Any, *, level: int, wait_s: float, cluster: str = "") -> None:
        self.ch, self.level, self.wait_s = ch, level, wait_s
        self.cluster = cluster
        self._deadline: float | None = None
        self.seen: set[str] = set()
        self.unmatched: list[_Unmatched] = []
        self._late: dict[str, bool] = {}

    def deadline(self) -> float:
        """Set when first asked for, so the statements before a file's first wait do
        not use up its budget."""
        if self._deadline is None:
            self._deadline = time.monotonic() + self.wait_s
        return self._deadline

    # -- system.mutations, on every replica ---------------------------------------

    def _read(self, table: str) -> list[tuple[Any, ...]]:
        """The table's rows of every replica's system.mutations, the local one where
        the cluster is unknown. A replica that does not answer is retried until the
        deadline."""
        params = {"db": database(), "table": table}
        settings = {"skip_unavailable_shards": 1 if self.level == 3 else 0}
        while True:
            try:
                return self._read_once(params, settings)
            except Exception as e:
                # A replica that did not answer: retried until the deadline.
                if not no_answer(e):
                    raise
                if time.monotonic() >= self.deadline():
                    raise MutationError(
                        f"system.mutations unreadable until the deadline: {type(e).__name__}"
                    ) from e
                print(f"    … system.mutations read failed ({type(e).__name__}); retrying")
                time.sleep(1.0)

    def _read_once(self, params: dict[str, Any], settings: dict[str, int]) -> list[tuple[Any, ...]]:
        if self.cluster:
            source = f"clusterAllReplicas('{self.cluster}', system.mutations)"
            try:
                q = _MUTATIONS_SQL.format(source=source)
                return list(self.ch.query(q, parameters=params, settings=settings).result_rows)
            except Exception as e:
                if error_code(e) != _CLUSTER_DOESNT_EXIST:
                    raise
                # chDB, or a server without the cluster: one node, so the file's
                # later reads go to the local table at once.
                self.cluster = ""
        q = _MUTATIONS_SQL.format(source="system.mutations")
        return list(self.ch.query(q, parameters=params).result_rows)

    def _mutations(self, table: str) -> dict[str, _Listed]:
        """Every mutation the table lists, in any state, by id."""
        out: dict[str, _Listed] = {}
        for mid, command, is_done, reason, parts in self._read(table):
            m = out.setdefault(str(mid), _Listed(str(command)))
            if not is_done and reason:
                m.state, m.detail = "failed", str(reason)
            elif not is_done and m.state != "failed":
                m.state, m.detail = "running", f"{parts} part(s) to do"
        return out

    def _lists_late(self, table: str) -> bool:
        """Whether loom.`table` may list its mutation after the ALTER returns: a
        replicated or shared engine, or a table the server does not show."""
        if table not in self._late:
            row = table_row(self.ch, table)
            self._late[table] = row is None or row[0].startswith(("Replicated", "Shared"))
        return self._late[table]

    # -- one statement -------------------------------------------------------------

    def run(self, index: int, stmt: str, table: str, issue: Callable[[], None]) -> None:
        """Run statement `index` of the file, which mutates loom.`table`: wait on its
        mutation that an earlier run left not done, or issue it with `issue()` and
        wait on the mutation it started."""
        # The client sends the statement with its database named, and the server
        # stores its command so.
        formatted = self._formatted(qualify(stmt))
        listed = self._mutations(table)
        left = sorted(
            mid for mid, m in listed.items() if m.state != "done" and is_whole(m.command, formatted)
        )
        if left:
            print(f"    ~ an earlier run started {', '.join(left)}: waiting on it")
            self._wait(table, left)
            return
        before = set(listed)
        late = self._lists_late(table)
        issue()
        started = time.monotonic()
        for at in _LOOKS if late else (0.0,):
            time.sleep(max(0.0, started + at - time.monotonic()))
            new = self._new_matching(table, formatted, before)
            if new:
                self._wait(table, new)
                return
        if late:
            self.unmatched.append(_Unmatched(index, table, formatted, before, started))

    def finish(self) -> None:
        """The read before the file is recorded, at least _GRACE after each statement
        that showed no mutation: one a replica showed only after the looks is waited
        on."""
        if self.unmatched:
            last = max(u.started for u in self.unmatched)
            time.sleep(max(0.0, last + _GRACE - time.monotonic()))
        for u in self.unmatched:
            new = [
                i for i in self._new_matching(u.table, u.formatted, u.before) if i not in self.seen
            ]
            if new:
                print(f"    ~ statement {u.index} started {', '.join(new)} after all: waiting")
                self._wait(u.table, new)

    def _formatted(self, stmt: str) -> str:
        rows = self.ch.query(
            "SELECT formatQuerySingleLine({q:String})", parameters={"q": stmt}
        ).result_rows
        return str(rows[0][0])

    def _new_matching(self, table: str, formatted: str, before: set[str]) -> list[str]:
        return sorted(
            mid
            for mid, m in self._mutations(table).items()
            if mid not in before and matches(m.command, formatted)
        )

    def _wait(self, table: str, ids: list[str]) -> None:
        """Block until every id is done. A failed id, one that stops being listed,
        or the deadline raises, and the file stays unrecorded."""
        self.seen.update(ids)
        poll, announced = 0.5, False
        while True:
            listed = self._mutations(table)
            for mid in ids:
                m = listed.get(mid)
                if m is None:
                    raise MutationError(
                        f"mutation {mid} on loom.{table} is no longer listed (killed?); "
                        "the next run issues its statement again"
                    )
                if m.state == "failed":
                    raise MutationError(
                        f"mutation {mid} on loom.{table} failed: {m.detail[:400]}; "
                        "every run stops here until it is removed with KILL MUTATION"
                    )
            running = [(mid, listed[mid].detail) for mid in ids if listed[mid].state == "running"]
            if not running:
                return
            if time.monotonic() >= self.deadline():
                shown = ", ".join(f"{mid} ({detail})" for mid, detail in running[:5])
                raise MutationError(
                    f"mutation(s) on loom.{table} still running after {self.wait_s:.0f} s: "
                    f"{shown}; not recorded, and the next run waits on them"
                )
            if not announced:
                announced = True
                print(f"    … waiting for {len(running)} mutation(s) on loom.{table}")
            time.sleep(min(poll, max(0.0, self.deadline() - time.monotonic())))
            poll = min(poll * 2, 5.0)
