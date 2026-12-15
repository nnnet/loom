"""The publication lanes: in Postgres mode, `LOOM_PG_PUBLISH_LANES` lanes a cell take the
deliveries whose lease ran out and publish them, a pass at a time
(`pg_delivery.lane_pass`).

A lane is a slot, a row of `loom.leases` named `publish_lane/<i>`. Each serving process
keeps a presence row, `publisher/<holder>`, and holds at most ceil(lanes / live presence
rows) slots: each second it takes a free slot while it holds fewer and gives one back
while it holds more, so no process keeps every slot while another holds none. Any lane
claims any due delivery, so a dead lane strands only what it claimed, for its lease, and
its slot frees at its TTL. A lane passes every `LOOM_PG_PUBLISH_INTERVAL_MS`, but no more
often than every `MIN_PAUSE_S`; a pass that lands nothing and gets no outcome puts the lane
in outage mode, a tenth of the rows once a second, until a pass lands. Before the first
pass the process reads each sent table's partition key once (`pg_publish.read_partitions`).
Each check also counts the slots with a live row and reads `synchronous_standby_names`,
for the gauges (`loom.pg.publish_lane_unheld_s`, `loom.pg.sync_standbys_dropped`), and logs
an error when the standbys a commit waits for are dropped; publishing goes on. On a stop,
each lane ends its pass and the process deletes its slot and presence rows.
storage-authority.md, "Delivery".
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import math
import time

from server.core import leases, pg, pg_profile
from server.core.ch import set_query_tag
from server.core.error_summary import error_summary
from server.memory.app import pg_delivery
from server.memory.store import pg_publish
from server.observability import pg_pipeline
from server.settings import settings

log = logging.getLogger(__name__)

# The lanes' statements carry this query tag and no quota key: usage_cost_rollup splits
# their ClickHouse work by each org's published revisions (`pub.rows`).
TAG = "pg_lanes"
PRESENCE = "publisher/"
SLOT = "publish_lane/"
# not a setting: how long the slots and presence row of a process that died stay held
TTL_S = 10.0
# not a setting: how often a process looks for a slot to take or give back
CHECK_S = 1.0
# not a setting: outage mode's pass interval; re-claims stay near lanes × a tenth of a batch
OUTAGE_PAUSE_S = 1.0
# A lane's shortest pause, so LOOM_PG_PUBLISH_INTERVAL_MS 0 does not send Postgres claim
# after claim.
# not a setting: a floor under that setting, not a knob of its own
MIN_PAUSE_S = 0.05
# not a setting: how long a stop waits for the lanes' passes and sends alone to end
STOP_WAIT_S = 5.0


class Lanes:
    """This process's presence row, the lane slots it holds and a task for each lane."""

    def __init__(self, holder: str | None = None) -> None:
        self.holder = holder or leases.default_holder()
        self.presence: leases.Lease | None = None
        self.slots: dict[int, leases.Lease] = {}
        self.tasks: set[asyncio.Task[None]] = set()
        # The task running `run`.
        self.runner: asyncio.Task[None] | None = None
        self.stopping = False
        # Whether the last check found the standbys named; None before the first.
        self.standbys: bool | None = None
        # When a check first found a slot with no live row, since every slot last had one
        # (monotonic); None while each has one.
        self.unheld_since: float | None = None

    async def run(self) -> None:
        """Read the sent tables' partition keys, then check the slots each second until
        the stop."""
        set_query_tag(TAG)
        while not self.stopping:
            try:
                pg_delivery.split_sends(await pg_publish.read_partitions())
                break
            except Exception as e:  # noqa: BLE001 — no lane passes before the keys are read
                log.warning("pg_lanes: partition keys not read: %s", error_summary(e))
            await asyncio.sleep(CHECK_S)
        while not self.stopping:
            try:
                await self.balance()
            except Exception as e:  # noqa: BLE001 — the next check tries again
                log.warning("pg_lanes: slots not checked: %s", error_summary(e))
            await asyncio.sleep(CHECK_S)

    async def balance(self) -> None:
        """One check: the presence row kept, the slots lost given up, then one slot given
        back, or free ones taken, toward this process's share."""
        if self.presence is None or self.presence.lost:
            self.presence = await leases.take(
                PRESENCE + self.holder, ttl_s=TTL_S, renew=True, holder=self.holder
            )
            if self.presence is None:
                return
        for i, slot in list(self.slots.items()):
            if slot.lost:
                await self._give_back(i)
        lanes = settings.pg_publish_lanes
        share = math.ceil(lanes / max(1, await leases.live_rows(PRESENCE)))
        if len(self.slots) > share:
            await self._give_back(max(self.slots))
        for i in range(lanes):
            if len(self.slots) >= share:
                break
            if i in self.slots:
                continue
            taken = await leases.take(f"{SLOT}{i}", ttl_s=TTL_S, renew=True, holder=self.holder)
            if taken is not None:
                self._start(i, taken)
        await self._check(lanes)

    def _start(self, i: int, slot: leases.Lease) -> None:
        self.slots[i] = slot
        # A context of its own: no caller's query tag or budget is charged for its passes.
        task = asyncio.get_running_loop().create_task(
            self._lane(i, slot), name=f"pg-lane-{i}", context=contextvars.Context()
        )
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _give_back(self, i: int) -> None:
        """Stop lane `i` after its pass and delete its slot row: another lane may take the
        slot at once, since any lane claims any due delivery."""
        await self.slots.pop(i).release()

    async def _lane(self, i: int, slot: leases.Lease) -> None:
        set_query_tag(TAG)
        outage = False
        while not self.stopping and self.slots.get(i) is slot:
            began = time.monotonic()
            if slot.held:
                outage = await _pass(i, outage)
            interval = max(MIN_PAUSE_S, settings.pg_publish_interval_ms / 1000)
            pause = OUTAGE_PAUSE_S if outage else interval
            await asyncio.sleep(max(0.0, pause - (time.monotonic() - began)))

    async def _check(self, lanes: int) -> None:
        """The cell's slots and standbys, for the gauges: how long a slot has had no live
        row, and whether the standbys a commit waits for are dropped, which only
        LOOM_PG_DURABILITY=synchronous asks for (its boot refuses none named)."""
        held = await leases.live_named([f"{SLOT}{i}" for i in range(lanes)])
        now = time.monotonic()
        if held >= lanes:
            self.unheld_since = None
        elif self.unheld_since is None:
            self.unheld_since = now
        names, _ = await pg_profile.standby_state()
        named = bool(names.strip())
        if self.standbys and not named:
            log.error(
                "pg_lanes: synchronous_standby_names is empty: a commit is acknowledged on "
                "the primary alone, and a failover can lose a revision already published"
            )
        elif self.standbys is False and named:
            log.info("pg_lanes: synchronous_standby_names names standbys again")
        self.standbys = named
        unheld_s = 0.0 if self.unheld_since is None else now - self.unheld_since
        dropped = not named and settings.pg_durability == "synchronous"
        pg_pipeline.set_lane_check(pg_pipeline.LaneCheck(unheld_s, dropped))

    async def stop(self, timeout_s: float = STOP_WAIT_S) -> None:
        """End each lane's pass, the sends alone with them, within `timeout_s`, then
        delete the slot and presence rows."""
        self.stopping = True
        until = time.monotonic() + timeout_s
        if self.runner is not None:
            self.runner.cancel()  # a take it is sending releases what it wrote
            await asyncio.gather(self.runner, return_exceptions=True)
        if self.tasks:
            _, pending = await asyncio.wait(set(self.tasks), timeout=timeout_s)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await pg_delivery.drain_alone(max(0.0, until - time.monotonic()))
        held = [*self.slots.values(), *([self.presence] if self.presence else [])]
        self.slots.clear()
        await asyncio.gather(*(leases.release_shielded(lease) for lease in held))


async def _pass(i: int, outage: bool) -> bool:
    """One pass of lane `i`; returns whether the lane is in outage mode after it: a pass
    that landed nothing and got no outcome starts it, one that landed ends it."""
    try:
        done = await pg_delivery.lane_pass(outage=outage, lane=i)
    except Exception as e:  # noqa: BLE001 — the lane goes on; the next pass tries again
        log.warning("pg_lanes: lane %d pass failed: %s", i, error_summary(e))
        return outage
    if done.published:
        log.log(
            logging.INFO if outage else logging.DEBUG,
            "pg_lanes: lane %d published %d revisions",
            i,
            done.published,
        )
        return False
    if done.unanswered and not outage:
        log.warning("pg_lanes: lane %d: a pass landed nothing and got no answer; outage mode", i)
        return True
    return outage


_lanes: Lanes | None = None


def start() -> asyncio.Task[None] | None:
    """This process's lanes, in Postgres mode with delivery on (`LOOM_PG_DELIVERY_ENABLED`);
    None otherwise. ClickHouse-only runs none. Every serving process runs them, whether
    or not it runs background work: the lanes are the only sender of what its requests
    commit."""
    global _lanes
    if not pg.enabled() or not settings.pg_delivery_enabled:
        return None
    _lanes = Lanes()
    _lanes.runner = asyncio.get_running_loop().create_task(
        _lanes.run(), name="pg-lanes", context=contextvars.Context()
    )
    return _lanes.runner


async def stop() -> None:
    """At shutdown: the lanes end their passes and give up their rows."""
    global _lanes
    lanes, _lanes = _lanes, None
    if lanes is not None:
        await lanes.stop()
