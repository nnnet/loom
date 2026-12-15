"""The first attach's judgment of the cell's processes, from their heartbeats
(docs/architecture/cells.md, "Attaching a cell" and "The heartbeat's keys").

Every check reads the instance rows of every deployment sharing the ClickHouse, as prepare
does, stopped rows included (`instances.read_recent`), and their cell rows from this cell's
Postgres (`instances.read_cell_rows`), and judges in one order:

- `cell` first: a live process whose `LOOM_CELL` is unset or another cell refuses at once;
  a stopped one, or a row with no cell row that is no longer live, may still be writing
  for the widened window after its stop beat, and is refused, or waited on until it ages
  out, as the caller's `stopped_unset` says. A process under the ClickHouse authority
  writes no cell row: a live one started more than `instances.boot_allowance_s()` ago
  refuses at once, and a younger one is waited on as booting;
- then the keys a current build reports (`serves`, `marked`, `router`): a cell row
  without them refuses, even while booting;
- then booting: a live instance with no cell row yet, no tenancy mode yet, `marked` null,
  or `router` null where `serves` is true in `recording` or `enforced`, is waited on;
  `marked` false, or `router` false where `serves` is true, refuses, naming the process
  and the router's cause;
- then the fingerprint: each live process's matches `loom.cell_self`'s current or next;
- and the cell state: one still reporting `open` (a read from before prepare) is waited
  on, named so in its refusal at the deadline; one reporting `partial` refuses in every
  check, before the commit included; in the final checks a live process still reporting
  `recording` is waited on.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from server.cli.cell_attach_pg import Wait
from server.core import cell, instances
from server.core.cell_ch import Refusal, Refused

StoppedUnset = Literal["refuse", "wait"]


def widened_window_s() -> float:
    """The live window plus what a stopping process still does after its stop beat: it
    drains its ClickHouse writes, then settles cut-off ones. A process whose last beat,
    stopped or not, is younger than this may still write."""
    from server.insights.app.provider_barrier import SHUTDOWN_RETIRE_S

    return instances.live_window_s() + instances.SHUTDOWN_DRAIN_BUDGET_S + SHUTDOWN_RETIRE_S


@dataclass(frozen=True)
class Beat:
    """One process: its instance row (`live`: inside the live window and not stopped;
    `booted`: started more than `instances.boot_allowance_s()` ago) and its cell row
    (`cell` None when it wrote none), the fingerprint JSON decoded."""

    instance_id: str
    live: bool
    stopped: bool
    keys_fp: str
    last_beat: str
    started_at: str = ""
    booted: bool = False
    cell: str | None = None
    mode: str = ""
    value: dict[str, Any] | None = None


async def read_beats(ch: Any, *, since: str | None = None) -> list[Beat]:
    rows = await instances.read_recent(ch, window_s=widened_window_s(), since=since)
    by_id = await instances.read_cell_rows([str(r["instance_id"]) for r in rows])
    out = []
    for r in rows:
        found = by_id.get(str(r["instance_id"]))
        beat = Beat(
            instance_id=str(r["instance_id"]),
            live=bool(r["live"]),
            stopped=bool(r["stopped"]),
            keys_fp=str(r["keys_fp"]),
            last_beat=str(r["last_beat"]),
            started_at=str(r["started"]),
            booted=bool(r["booted"]),
            cell=None if found is None else str(found["cell"]),
            mode="" if found is None else str(found["tenancy_mode"]),
            value=None if found is None else _decoded(str(found["fingerprint"])),
        )
        out.append(beat)
    return out


def _decoded(text: str) -> dict[str, Any] | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


BOOTING = "still booting at the end of {until}"
# A process under the ClickHouse authority, or one writing to another Postgres, leaves no
# cell row here: a young one looks booting.
NO_CELL_ROW = (
    "reports no cell row at the end of {until}: still booting, it runs under the "
    "ClickHouse authority, which writes none (a cell needs LOOM_STORAGE_AUTHORITY=postgres "
    "on every process), or its LOOM_PG_DSN is not this cell's Postgres"
)
STOPPED_NO_ROW = (
    "stopped with no cell row (booting, under the ClickHouse authority, or with a "
    "LOOM_PG_DSN that is not this cell's Postgres)"
)
STALE_OPEN = (
    "still reports cell state 'open', a read from before prepare, at the end of {until}: "
    "check its log for 'cell state: read failed' or 'cell heartbeat failed' and that its "
    "LOOM_PG_DSN is this cell's Postgres"
)
STALE_RECORDING = (
    "still reports cell state 'recording' at the end of {until}: check its log for 'cell "
    "state: read failed' or 'cell heartbeat failed', that its LOOM_PG_DSN is this cell's "
    "Postgres and that its LOOM_TENANCY_MODE_CACHE_S is attach's"
)


@dataclass
class Verdict:
    """What one read found: its refusals, the processes waited on, and the live ones."""

    refusals: list[Refusal] = field(default_factory=list)
    # Id to its refusal at the deadline, a template on `until`.
    booting: dict[str, str] = field(default_factory=dict)
    # Still reporting `recording` after the commit.
    recording: list[str] = field(default_factory=list)
    # A stopped process with `LOOM_CELL` unset or another cell, or with no cell row: id
    # to what it did.
    aging: dict[str, str] = field(default_factory=dict)
    live: int = 0
    keys_fps: set[str] = field(default_factory=set)
    scim: bool = False


def judge(
    beats: Iterable[Beat],
    name: str,
    accepted: Iterable[Mapping[str, Any] | None],
    stopped_unset: StoppedUnset,
    *,
    enforced: bool = False,
) -> Verdict:
    """The verdict on `beats` for the cell `name`, whose processes run `accepted` (its
    `loom.cell_self` current and next). With `enforced` (the mode is committed), a live
    process that still reports `recording` is waited on: it serves from that read until
    its next refresh (`LOOM_TENANCY_MODE_CACHE_S`), and reports it until the beat after."""
    values = [v for v in accepted if v is not None]
    out = Verdict()
    for b in beats:
        who = f"process {b.instance_id}"
        if b.cell is None:
            _no_cell_row(out, b, stopped_unset)
            continue
        if b.cell != name:
            runs = f"runs with LOOM_CELL={b.cell}" if b.cell else "runs with LOOM_CELL unset"
            if b.live:
                out.refusals.append(Refusal(who, f"{runs}: set LOOM_CELL={name} on it"))
            else:
                _stopped(out, b, f"{runs} and stopped", stopped_unset)
            continue
        if not b.live:
            continue
        value = b.value or {}
        if not all(k in value for k in ("serves", "marked", "router")):
            out.refusals.append(
                Refusal(who, "reports no serves, marked or router key: upgrade it to this release")
            )
            continue
        if value["marked"] is False:
            out.refusals.append(
                Refusal(
                    who,
                    "its Postgres sessions lose the tenancy marker (a pooler?): point "
                    "LOOM_PG_DSN straight at Postgres",
                )
            )
            continue
        serves = value["serves"] is True
        if serves and value["router"] is False:
            why = value.get("router_why") or "no cause reported"
            out.refusals.append(Refusal(who, f"cannot read its router: {why}"))
            continue
        if (
            value["marked"] is None
            or (serves and value["router"] is None and b.mode in cell.MODES)
            or b.mode == ""
        ):
            out.booting[b.instance_id] = BOOTING
            continue
        fields = value.get("fields")
        if not isinstance(fields, dict) or not any(cell.matches(fields, v) for v in values):
            out.refusals.append(
                Refusal(who, "runs neither loom.cell_self's current nor its next configuration")
            )
            continue
        if b.mode == "open":
            out.booting[b.instance_id] = STALE_OPEN
            continue
        # Prepare writes the full set in one transaction: `partial` reads other rows, or
        # rows from before a prepare rerun wrote the missing ones back.
        if b.mode not in cell.MODES:
            out.refusals.append(
                Refusal(
                    who,
                    f"reports cell state {b.mode!r}: right after a loom cell prepare that "
                    "wrote missing rows back, rerun attach once it rereads them; otherwise "
                    "check that its LOOM_PG_DSN is this cell's Postgres, then run loom "
                    "doctor with its settings",
                )
            )
            continue
        if enforced and b.mode == "recording":
            out.recording.append(b.instance_id)
            continue
        out.live += 1
        out.keys_fps.add(b.keys_fp)
        out.scim = out.scim or bool(fields.get("scim"))
    return out


def _no_cell_row(out: Verdict, b: Beat, stopped_unset: StoppedUnset) -> None:
    if not b.live:
        _stopped(out, b, STOPPED_NO_ROW, stopped_unset)
    elif not b.booted:
        out.booting[b.instance_id] = NO_CELL_ROW
    else:
        out.refusals.append(
            Refusal(
                f"process {b.instance_id}",
                f"reports no cell row though it started at {b.started_at}: it runs under "
                "the ClickHouse authority, which writes none (a cell needs "
                "LOOM_STORAGE_AUTHORITY=postgres on every process), its LOOM_PG_DSN is not "
                "this cell's Postgres, or check its log for 'cell heartbeat failed'",
            )
        )


def _stopped(out: Verdict, b: Beat, what: str, stopped_unset: StoppedUnset) -> None:
    if stopped_unset == "wait":
        out.aging[b.instance_id] = what
        return
    out.refusals.append(
        Refusal(
            f"process {b.instance_id}",
            f"{what} at {b.last_beat}, and may still be writing (its drain and retirement "
            "after its stop beat)",
        )
    )


def final_refusals(verdict: Verdict) -> list[Refusal]:
    out = []
    if not verdict.live and not verdict.booting:
        out.append(Refusal("processes", "no live process of this cell reports a heartbeat"))
    if len(verdict.keys_fps) > 1:
        out.append(
            Refusal(
                "processes",
                "the live processes report different root-secret fingerprints (keys_fp): "
                "finish the root-secret rollout first",
            )
        )
    return out


async def settle(
    read: Callable[[], Awaitable[list[Beat]]],
    judge_beats: Callable[[list[Beat]], Verdict],
    wait: Wait,
    *,
    extend_s: float = 0.0,
    until: str = "--wait",
) -> Verdict:
    """Read and judge until nothing is waited on: Refused at the first refusal, and once
    `wait` runs out naming what was waited on and `until`, the wait's name. With
    `extend_s`, the deadline is extended once, to `extend_s` past the first sight of the
    last process first seen booting."""
    with wait.counting():
        return await _settle(read, judge_beats, wait, extend_s, until)


async def _settle(
    read: Callable[[], Awaitable[list[Beat]]],
    judge_beats: Callable[[list[Beat]], Verdict],
    wait: Wait,
    extend_s: float,
    until: str,
) -> Verdict:
    first_seen: dict[str, float] = {}
    extended = False
    while True:
        verdict = judge_beats(await read())
        if verdict.refusals:
            raise Refused(verdict.refusals)
        if not verdict.booting and not verdict.recording and not verdict.aging:
            if refusals := final_refusals(verdict):
                raise Refused(refusals)
            return verdict
        for i in verdict.booting:
            first_seen.setdefault(i, wait.used())
        if await wait.pause():
            continue
        if extend_s and not extended and verdict.booting:
            extended = True
            wait.seconds = max(wait.seconds, max(first_seen[i] for i in verdict.booting) + extend_s)
            if await wait.pause():
                continue
        raise Refused(waited_refusals(verdict, until))


def waited_refusals(verdict: Verdict, until: str) -> list[Refusal]:
    """The refusals for what `verdict` waits on once `until`, the wait's name, runs out."""
    return (
        [Refusal(f"process {i}", why.format(until=until)) for i, why in verdict.booting.items()]
        + [Refusal(f"process {i}", STALE_RECORDING.format(until=until)) for i in verdict.recording]
        + [
            Refusal(f"process {i}", f"{what}, and not aged out within {until}")
            for i, what in verdict.aging.items()
        ]
    )


# -- the rescan's watch ----------------------------------------------------------------

_READ_TIMEOUT_S = 30.0  # not a setting: one heartbeat read's bound
_SKEW_S = 10.0  # not a setting: a margin for clock skew between ClickHouse hosts


def watch_period_s() -> float:
    """`T'`: how long a row whose window reaches past the rescan's start is kept before the
    leader's sweep may drop it, less a margin for clock skew."""
    return instances.PRUNE_AFTER_S - widened_window_s() - _SKEW_S


def prune_window_refusals() -> list[Refusal]:
    """A heartbeat interval so long that the leader may sweep a stopped process's rows
    before step 4's watch reads them refuses before any write."""
    if watch_period_s() < 2 * _READ_TIMEOUT_S:
        return [
            Refusal(
                "LOOM_INSTANCE_HEARTBEAT_SECONDS",
                "so long that a stopped process's rows can be swept before attach reads "
                "them: lower it",
            )
        ]
    return []


class Watch:
    """The processes seen during step 4's rescan, read every `T' / 2` from the rescan's
    start (`since`), so a process that ran during it with `LOOM_CELL` unset or another
    cell, or with no cell row and not live at the last read (stopped, killed, or swept),
    is refused at the end even once the leader swept its rows. A process seen with no cell
    row and live at the last read is left to the final checks' judgment."""

    def __init__(
        self, ch: Any, since: str, name: str, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.ch, self.since, self.name = ch, since, name
        self._clock = clock
        self.cell_ids: set[str] = set()
        self.unset: dict[str, str] = {}
        self.no_cell: dict[str, str] = {}
        self.live: set[str] = set()
        self.gap = False
        self._good = clock()

    async def read_once(self) -> list[Beat]:
        try:
            async with asyncio.timeout(_READ_TIMEOUT_S):
                beats = await read_beats(self.ch, since=self.since)
        except Exception:  # A failed read still checks whether the heartbeat watch has a gap.
            self._check_gap()
            raise
        self._check_gap()
        self._good = self._clock()
        for b in beats:
            if b.cell == self.name:
                self.cell_ids.add(b.instance_id)
            elif b.cell is not None:
                self.unset[b.instance_id] = b.last_beat
            else:
                # Booting, or under the ClickHouse authority, which writes no cell row.
                self.no_cell[b.instance_id] = b.last_beat
        self.live = {b.instance_id for b in beats if b.live}
        return beats

    def _check_gap(self) -> None:
        if self._clock() - self._good > watch_period_s():
            self.gap = True

    async def run(self) -> None:
        """Read until cancelled; a failed read is retried at the next period."""
        while True:
            await asyncio.sleep(watch_period_s() / 2)
            try:
                await self.read_once()
            except Exception:  # noqa: BLE001 — a failed read is retried; a gap refuses
                continue

    def refusals(self) -> list[Refusal]:
        out = [
            Refusal(
                f"process {i}",
                f"ran with LOOM_CELL unset or another cell during the rescan (last beat {at})",
            )
            for i, at in sorted(self.unset.items())
        ]
        out += [
            Refusal(
                f"process {i}",
                f"ran during the rescan with no cell row (last beat {at}): it stopped while "
                "booting, runs under the ClickHouse authority, which writes none, or its "
                "LOOM_PG_DSN is not this cell's Postgres",
            )
            for i, at in sorted(self.no_cell.items())
            if i not in self.cell_ids and i not in self.live
        ]
        if self.gap:
            out.append(
                Refusal(
                    "heartbeats",
                    "not read for longer than the leader keeps a stopped process's rows: "
                    "rerun attach",
                )
            )
        return out
