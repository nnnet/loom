"""Postings fill: completes each namespace's postings, checks them hourly and removes
the postings of chunks that are gone.

`loom.chunk_terms_mv` writes a chunk's postings inside its insert. It cannot write the
postings of a chunk stored before it, say that a namespace's postings are complete, or
remove the postings of chunks a path deleted without naming the table (a retention
that drops chunks, a build that predates the table).
One pass takes every namespace that holds a chunk of the serving model the view would
write, those with no `terms` row first, then those still filling, then the complete
ones, the largest first in each, and does for each what its row asks
(`TermsState.step`):

**Sweep.** One walk of the namespace's chunks along `(source_uri, chunk_idx)`, in
batches of `FILL_BATCH_ROWS` chunk rows. A batch is counted first: the chunks the view
would write, retired versions included, that hold no chunk row. Only a batch that lacks
some is filled, by one `INSERT … SELECT` of the view's own select under a time limit of
`FILL_SECONDS`. Before that statement the `terms` row is written with the cursor and
ClickHouse's clock as the fill's start, and the statement refuses to start more than
`START_SLACK_SECONDS` after it. A sweep that filled nothing is a clean check:
the row says `complete`, no sooner than `COMPLETE_HOLD_SECONDS` after the last fill
started. A sweep that filled something leaves `filling`, and the next pass sweeps
again. A namespace written after the view is therefore complete after one sweep that
inserts nothing, and one written before it after two. A complete namespace is swept
again every `CHECK_SECONDS`, and at once when a process below the table's migration
has beaten since its last check; what such a sweep fills is counted as a hole.

**Orphans.** At the end of a sweep the pass reads the version ids of chunk rows whose
version has no chunk the view would write, and keeps up to `ORPHANS_PER_READ` of them
in the row. An id is deleted once a second read, `ORPHAN_CONFIRM_SECONDS` later, still
finds it: the term rows, a count of the term rows left, then every row of the ids
(`chunk_terms.delete_version_ids`). A pass sends at most `MAX_ORPHAN_DELETES` such
statements, and none while a mutation of the table is unfinished.

**Reset.** A `terms_reset` row newer than the one the `terms` row names: the pass
writes `filling` and nothing else. A later pass, `RESET_HOLD_SECONDS` after that row,
deletes the namespace's postings as an erasure of the namespace does and sweeps from
the start. A process stopped between the delete and the sweep finds the same row and
deletes again, and so does the next pass after a delete that a chunk written during
it kept from removing every row.

**Stored length.** When an active part of loom.chunks holds no stored `doc_len` and
the table has no unfinished mutation, the pass asks ClickHouse to materialize the
column, once and without waiting.

The cursor and the state are rows, so a stopped process resumes. Two processes that
sweep at once write the same postings twice; the table is a `ReplacingMergeTree`, and
a duplicate is one row after a merge. A pass starts no batch after
`PASS_BUDGET_SECONDS`, and one that stopped there with postings left to write is
followed by the next after the behind interval.

A namespace erasure deletes the namespace's chunks, postings and state rows. A pass
that read the namespace before it writes no row for it: each write that follows the
pass's own read of the namespaces reads the namespace again first.

Under the Postgres authority the state rows are Postgres's, and each fill's start is
stamped on Postgres's clock (`pg_state`). The fill's start bound stays on ClickHouse's:
the stamp commits after that clock read and before the statement is sent, so the fence
still covers the statement.
"""

from __future__ import annotations

import json
import logging
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from server.core import instances, org_registry
from server.core.ch import get_client, set_query_tag
from server.core.error_summary import error_summary
from server.core.logging_config import log_value
from server.core.repo_base import _CHClient
from server.core.vectors.index.domain import FILL_STARTED_AT
from server.embedding import get_embedder
from server.erasure.app import saga_steps
from server.knowledge.domain.chunk_terms import (
    CHECKED_AT,
    COMPLETE,
    FILL_BATCH_ROWS,
    FILL_SECONDS,
    FILLING,
    MAX_ORPHAN_DELETES,
    MIGRATION,
    ORPHAN_CONFIRM_SECONDS,
    PHASE_RESET,
    PHASE_SWEEP,
    START_SLACK_SECONDS,
    STEP_DELETE,
    STEP_HOLD,
    STEP_ORPHANS,
    STEP_RESET,
    STEP_SWEEP,
    SUSPECTS_AT,
    TERMS_TIMES,
    Cursor,
    TermsState,
)
from server.knowledge.store import chunk_terms as store
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

WORKER = "knowledge_chunk_terms"
ACTOR = "process:knowledge-chunk-terms"
# The work a pass starts: a batch begun inside it ends at its statements' limits, so a
# pass whose last fill runs to its limit still ends inside the pass deadline. A pass
# cancelled there resumes from the cursor it wrote before the batch.
PASS_BUDGET_SECONDS = 50.0  # not a setting: no batch starts later in a pass
# The pass deadline: the read of every namespace at its limit, the budget, and the
# count and the fill of the last batch at theirs.
# not a setting: each term is a bound of this module's own statements.
MAX_PASS_SECONDS = 3 * FILL_SECONDS + PASS_BUDGET_SECONDS + 10
# The version ids one read of a namespace's orphans keeps in its `terms` row.
ORPHANS_PER_READ = 500  # not a setting: bounds the row and one delete's id set
_STATES = (FILLING, COMPLETE)


@dataclass
class Pass:
    """What one pass reads once and counts."""

    # The serving embedding model: the chunks a search of documents reads.
    model: str
    # Milliseconds since the newest beat of a process below the table's migration.
    below_age_ms: int
    started: float = field(default_factory=time.monotonic)
    # Delete statements of orphans sent so far.
    deletes: int = 0
    outcome: Counter[str] = field(default_factory=Counter)

    def spent(self) -> bool:
        return time.monotonic() - self.started > PASS_BUDGET_SECONDS


_INSTRUMENTS: dict[str, Any] = {}
_COUNTERS = {
    "filled": "Chunks whose postings the fill wrote",
    "missing": "Chunks of a complete namespace whose postings a check had to write",
    "orphans_removed": "Document versions whose postings were removed after their chunks",
}


def _count(name: str, n: int) -> None:
    """Add `n` to `loom.knowledge.chunk_terms.<name>`. Never raises."""
    try:
        from opentelemetry import metrics

        if name not in _INSTRUMENTS:
            _INSTRUMENTS[name] = metrics.get_meter("loom.knowledge").create_counter(
                name=f"loom.knowledge.chunk_terms.{name}", description=_COUNTERS[name], unit="1"
            )
        _INSTRUMENTS[name].add(n)
    except Exception:  # noqa: BLE001 — telemetry must never fail a pass
        pass


def _gauge(states: Sequence[TermsState]) -> None:
    """Set `loom.knowledge.chunk_terms.namespaces` for each state, as the pass read the
    namespaces. Never raises."""
    try:
        from opentelemetry import metrics

        if "namespaces" not in _INSTRUMENTS:
            _INSTRUMENTS["namespaces"] = metrics.get_meter("loom.knowledge").create_gauge(
                name="loom.knowledge.chunk_terms.namespaces",
                description="Namespaces that hold document chunks, by the state of their postings",
                unit="1",
            )
        held = Counter(s.value if s.value in _STATES else "none" for s in states)
        for value in (*_STATES, "none"):
            _INSTRUMENTS["namespaces"].set(held[value], attributes={"state": value})
    except Exception:  # noqa: BLE001 — telemetry must never fail a pass
        pass


async def _write(
    state: TermsState,
    value: str,
    detail: dict[str, Any],
    *,
    stamp: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `terms` row: `detail`, with the times the held row carries, less
    the time of a read whose ids `detail` no longer holds."""
    dropped = {*stamp} if detail.get("suspects") else {*stamp, SUSPECTS_AT}
    await store.write_terms(
        state.org,
        state.namespace,
        value,
        detail=json.dumps(detail, sort_keys=True),
        keep=[key for key in TERMS_TIMES if key not in dropped],
        stamp=stamp,
        actor=ACTOR,
        ch=ch,
    )


async def _fill(
    state: TermsState,
    run: Pass,
    detail: dict[str, Any],
    after: Cursor,
    upto: Cursor,
    ch: _CHClient | None,
) -> None:
    """Record the fill's start in the `terms` row, then fill the batch. An erasure
    waits `FENCE_SECONDS` from that start, so the statement refuses to start more than
    `START_SLACK_SECONDS` after ClickHouse's clock as it was before the row's write: one
    that would start later, held behind other statements or sent again after a network
    error, writes nothing, and the next pass fills the batch from the cursor."""
    start_by_ms = await store.clock_ms(ch=ch) + round(START_SLACK_SECONDS * 1000)
    await _write(state, FILLING, detail, stamp=[FILL_STARTED_AT], ch=ch)
    await store.fill(
        state.org,
        state.namespace,
        model=run.model,
        after=after,
        upto=upto,
        start_by_ms=start_by_ms,
        ch=ch,
    )


async def _held(state: TermsState, run: Pass, ch: _CHClient | None) -> TermsState | None:
    """The namespace as it is now, or None when it holds no chunk of the model and no
    row of either slot: an erasure removed them since the pass read the namespaces, and
    a `terms` row written now would stay after it."""
    held = await store.state(state.org, state.namespace, model=run.model, ch=ch)
    return held if held.chunks or held.value or held.reset else None


async def _orphans(
    state: TermsState, run: Pass, detail: dict[str, Any], ch: _CHClient | None
) -> list[str]:
    """Delete the ids the row holds that a second read still finds without a chunk,
    then read the next ones into `detail`. The time keys the caller stamps: the read's,
    when it found some. Nothing while the second read is not due, the pass's deletes
    are spent or a mutation of the table is unfinished: the row keeps its ids."""
    suspects = state.suspects()
    age = state.ages_ms.get(SUSPECTS_AT)
    if suspects and age is not None:
        if age < ORPHAN_CONFIRM_SECONDS * 1000 or run.deletes + 2 > MAX_ORPHAN_DELETES:
            return []
        if await store.unfinished_mutations(ch=ch):
            return []
        gone = await store.orphans(
            state.org, state.namespace, model=run.model, limit=len(suspects), among=suspects, ch=ch
        )
        if gone:
            pass_context.check_stop()
            run.deletes += 2
            await store.delete_version_ids(state.org, state.namespace, gone, ch=ch)
            run.outcome["orphans_removed"] += len(gone)
            _count("orphans_removed", len(gone))
    found = await store.orphans(
        state.org, state.namespace, model=run.model, limit=ORPHANS_PER_READ, ch=ch
    )
    if not found:
        detail.pop("suspects", None)
        return []
    # Decimal text: a JSON number above 2^53 does not survive every reader.
    detail["suspects"] = [str(i) for i in found]
    return [SUSPECTS_AT]


async def _sweep(state: TermsState, run: Pass, ch: _CHClient | None) -> str:
    """Walk the namespace from the row's cursor and fill each batch that lacks postings;
    at the end, read its orphans and write what the sweep found."""
    org, namespace = state.org, state.namespace
    resumed = state.cursor()
    after = resumed or store.START
    missing = int(state.detail.get("missing") or 0) if resumed else 0
    # What a check of a complete namespace fills is a hole.
    hole = bool(state.detail.get("hole")) if resumed else state.value == COMPLETE
    value = state.value or FILLING
    detail: dict[str, Any] = {"reset": state.reset, "phase": PHASE_SWEEP}
    if state.suspects():
        detail["suspects"] = [str(i) for i in state.suspects()]

    def walking() -> dict[str, Any]:
        return {**detail, "cursor": list(after), "missing": missing, "hole": int(hole)}

    done = False
    while not done:
        if run.spent():
            if await _held(state, run, ch) is None:
                return "idle"
            await _write(state, value, walking(), ch=ch)
            return "behind"
        pass_context.check_stop()
        upto, n = await store.batch_end(
            org, namespace, model=run.model, after=after, rows=FILL_BATCH_ROWS, ch=ch
        )
        if n:
            lacking = await store.missing(
                org, namespace, model=run.model, after=after, upto=upto, ch=ch
            )
            if lacking:
                value = FILLING
                await _fill(state, run, walking(), after, upto, ch)
                missing += lacking
                run.outcome["chunks_filled"] += lacking
                _count("filled", lacking)
                if hole:
                    _count("missing", lacking)
            after = upto
        done = n < FILL_BATCH_ROWS
    stamp = [CHECKED_AT, *await _orphans(state, run, detail, ch)]
    detail["checked"] = {"missing": missing, "suspects": len(detail.get("suspects", ()))}
    # Read again: an erasure may have removed the namespace, or another process started
    # a fill, since the pass read the row.
    held = await _held(state, run, ch)
    if held is None:
        return "idle"
    value = COMPLETE if not missing and held.may_complete() else FILLING
    await _write(state, value, detail, stamp=stamp, ch=ch)
    return "complete" if value == COMPLETE else "filled" if missing else "settling"


async def advance(state: TermsState, run: Pass, *, ch: _CHClient | None = None) -> str:
    """Do what the namespace's state asks next, and say what was done."""
    step = state.step(below_age_ms=run.below_age_ms)
    if step in (STEP_SWEEP, STEP_ORPHANS) and state.suspects():
        # A sweep carries the ids into its row and an orphans turn reads each one: the
        # pass's read may hold the first alone.
        state = await store.whole(state)
    if step == STEP_RESET:
        if await _held(state, run, ch) is None:
            return "idle"
        # Alone in its pass: a search that reads this row stops reading the postings
        # before one of them is deleted.
        await _write(state, FILLING, {"reset": state.reset, "phase": PHASE_RESET}, ch=ch)
        return "reset"
    if step == STEP_HOLD:
        return "held"
    if step == STEP_DELETE:
        if await store.unfinished_mutations(ch=ch):
            return "held"
        pass_context.check_stop()
        if not await saga_steps.delete_chunk_terms_of_fill(state.org, state.namespace, ch=ch):
            # A chunk written during the delete kept the chunk rows of the others, which a
            # sweep reads as filled. The row still asks for the delete.
            return "held"
        if await _held(state, run, ch) is None:
            return "idle"
        detail = {"reset": state.reset, "phase": PHASE_SWEEP}
        await _write(state, FILLING, detail, ch=ch)
        return await _sweep(state._replace(value=FILLING, detail=detail), run, ch)
    if step == STEP_SWEEP:
        return await _sweep(state, run, ch)
    if step == STEP_ORPHANS:
        detail = {k: v for k, v in state.detail.items() if k not in TERMS_TIMES}
        stamp = await _orphans(state, run, detail, ch)
        if await _held(state, run, ch) is None:
            return "idle"
        await _write(state, state.value, detail, stamp=stamp, ch=ch)
        return "orphans"
    return "idle"


async def run_once(*, ch: _CHClient | None = None) -> dict[str, int]:
    """One pass over every namespace that holds a chunk the view would write or a row
    of either slot. With none, it is that one read."""
    model = get_embedder().model_name
    states = await store.states(model=model, ch=ch)
    if not states:
        _gauge(states)
        return {}
    # An org that is not active on this cell gets no posting and no row.
    refused = await org_registry.work_refused()
    below_age_ms, _live = await instances.read_below(get_client(), MIGRATION)
    run = Pass(model=model, below_age_ms=below_age_ms)
    for state in states:
        if not org_registry.takes_work(state.org, refused):
            continue
        if run.spent():
            run.outcome["waiting"] += 1
            continue
        try:
            run.outcome[await advance(state, run, ch=ch)] += 1
        except Exception as e:  # noqa: BLE001 — one namespace's failure must not cost the others their postings
            pass_context.note_failure(e, "postings fill")
            log.warning(
                "postings fill: %s/%s stays as it is: %s",
                log_value(state.org),
                log_value(state.namespace),
                error_summary(e),
            )
            run.outcome["errors"] += 1
    if await store.materialize_length(ch=ch):
        run.outcome["length_materialized"] += 1
    _gauge(states)
    return dict(run.outcome)


async def run_pass() -> dict[str, int]:
    set_query_tag(f"worker.{WORKER}")
    with record_pass(WORKER) as rec:
        outcome = await run_once()
        rec.outcome = dict(outcome)
    if outcome.get("behind") or outcome.get("waiting"):
        pass_context.mark_behind()
    elif set(outcome) <= {"idle", "held"}:
        pass_context.mark_idle()
    return outcome
