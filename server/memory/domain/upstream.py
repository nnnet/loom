"""The upstream rule: whether the claims a row rests on changed after the row last stood
behind them.

An edge `from_key → to_key` whose relation is `depends_on` or `derived_from`, other than a
run reflection's (`counted`), makes every live row at `from_key` a dependent of the rows
at `to_key`. A dependent's note on an edge compares the upstream key's claims at the
reference time `T` with its claims now, row by row (`changes`). `T` is the latest of the
edge's write, the first write of the dependent's current claim and the dependent's
current attestation (`reference_time`), so re-writing the edge, revising the row or
verifying it settles the note.

Every time is an event time (`event_times`): the running maximum, over a row's versions in
version order, of the version stamp's time, `invalid_at`, `tombstoned_at` and
`redacted_at`. A status change copies the old version forward with its `updated_at`, and a
judged supersede is stamped one above the version it retires, so neither dates a
departure; the stamp, the retirement time, the delete time and the redaction time do. A
`memory.amend` correction never held the key at a record time, so it is set aside before
anything else; an upstream correction stamped after `T` still reads `revised`.

A claim is a row's content (its hash, then the whitespace-collapsed decoded value) and
whether it is live (`live`). A redaction or an anonymize marker is no new claim. On a
dependent decision the realized-outcome clause is left out (`decision_statement.
premise_text`), so recording an outcome neither moves `T` nor settles a note.

Pure: no I/O. The store builds `Version` values; the caller reads the text of the
versions `SameClaims` asks for, only where two hashes differ.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, NamedTuple

from server.memory.domain.decision_schema import SCHEMA_NAME
from server.memory.domain.decision_statement import collapse_ws, premise_text
from server.memory.domain.expire_reasons import is_anonymized
from server.memory.domain.temporal_sql import SERVED_STATUSES
from server.memory.domain.trust import CONFIRMED_STATES, verification_state

WATCHED: Final = frozenset({"depends_on", "derived_from"})
ChangeKind = Literal["revised", "superseded", "retired", "expired"]
# The most source rows a moved row's history is followed through.
LINEAGE_HOPS: Final = 5

EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_SECOND: Final = timedelta(seconds=1)
_TICK: Final = timedelta(microseconds=1)


@dataclass(frozen=True, slots=True)
class Edge:
    """One `loom.operator_edges` row. `written_at` is its `created_at`, in whole seconds."""

    from_key: str
    to_key: str
    relation: str
    written_at: datetime
    author: str = ""
    run_id: str = "-"
    tombstoned: bool = False


@dataclass(frozen=True, slots=True)
class Version:
    """One version of a row as the history holds it. `stamped_at` is the version stamp's
    time (`rows.version_time`); `at` its event time, set by `event_times`. `held`: a
    person holds the row (pinned, locked or verified by a human). `moved_from` names the
    source row `(memory_id, memory_key)` of a moved row's marker; `correction` is a
    `memory.amend` correction."""

    memory_key: str
    memory_id: str
    agent: str
    user_id: str
    session_id: str
    version: int
    stamped_at: datetime
    status: str = "active"
    content_sha256: str = ""
    actor: str = ""
    memory_type: str = ""
    tombstoned_at: datetime | None = None
    invalid_at: datetime | None = None
    expires_at: datetime | None = None
    valid_to: datetime | None = None
    on_expire: str = ""
    superseded_by: str = ""
    duplicate_of: str = ""
    verified_by: str = ""
    verified_at: datetime | None = None
    verified_sha256: str = ""
    redacted_at: datetime | None = None
    redaction_reason: str = ""
    moved_from: tuple[str, str] | None = None
    correction: bool = False
    held: bool = False
    at: datetime = EPOCH

    @property
    def identity(self) -> tuple[str, str, str, str]:
        """The row's identity and key: `(agent, user_id, session_id, memory_key)`."""
        return (self.agent, self.user_id, self.session_id, self.memory_key)


class Successor(NamedTuple):
    """The live row that replaced a superseded or retired upstream row."""

    memory_key: str
    memory_id: str
    agent: str
    user_id: str
    session_id: str


@dataclass(frozen=True, slots=True)
class Change:
    """One changed upstream row on one edge. `row` is the row's newest version, `then` the
    version the dependent stood behind (None for a row that was not live then).
    `changed_by` is null for `retired` and `expired`, and for `superseded` until the
    successor is read."""

    edge: Edge
    row: Version
    kind: ChangeKind
    changed_at: datetime
    changed_by: str | None
    then: Version | None
    successor_id: str = ""
    successor: Successor | None = None


@dataclass(frozen=True, slots=True)
class Note:
    """A dependent row's note on one edge: its reference time and the changes after it."""

    dependent: Version
    edge: Edge
    since: datetime
    changes: tuple[Change, ...]


class KeepArgs(NamedTuple):
    """The arguments of the `memory.link` re-affirm that keeps a row resting on its
    upstream, in the row's namespace."""

    namespace: str
    from_key: str
    to_key: str
    relation: str
    successor_key: str | None


def keep_args(namespace: str, note: Note) -> KeepArgs:
    """The re-affirm that settles `note`'s edge: moved to the successor of the newest of
    its changed rows that was replaced at another key, if any was."""
    moved = [
        c.successor
        for c in sorted(note.changes, key=lambda c: c.changed_at, reverse=True)
        if c.successor is not None and c.successor.memory_key != note.edge.to_key
    ]
    edge = note.edge
    successor = moved[0].memory_key if moved else None
    return KeepArgs(namespace, edge.from_key, edge.to_key, edge.relation, successor)


def watches_upstream(relation: str, from_key: str, run_id: str) -> bool:
    """An edge of `relation` from `from_key`, written under `run_id`, raises notes: a
    watched relation, and not the reflection `run.complete` writes for its run."""
    return relation in WATCHED and from_key != f"reflection:{run_id}"


def counted(edge: Edge) -> bool:
    """A live edge that raises notes."""
    return not edge.tombstoned and watches_upstream(edge.relation, edge.from_key, edge.run_id)


def event_times(versions: Sequence[Version]) -> tuple[list[Version], list[Version]]:
    """The states of `versions` (any rows, any order), each with its event time, in version
    order per row; and the `memory.amend` corrections. A correction and the stamp between
    it and the head's copy two above it never held the key, so neither is a state."""
    by_id: dict[str, list[Version]] = {}
    for v in sorted(versions, key=lambda v: v.version):
        by_id.setdefault(v.memory_id, []).append(v)
    states: list[Version] = []
    corrections: list[Version] = []
    for rows in by_id.values():
        between = {v.version + 1 for v in rows if v.correction}
        at = EPOCH
        for v in rows:
            if v.correction:
                corrections.append(v)
                continue
            if v.version in between:
                continue
            stamps = (v.stamped_at, v.invalid_at, v.tombstoned_at, v.redacted_at)
            at = max(at, *(s for s in stamps if s is not None))
            states.append(replace(v, at=at))
    return states, corrections


def standing(v: Version) -> bool:
    """Not deleted, and of a status a read serves."""
    return v.tombstoned_at is None and v.status in SERVED_STATUSES


def _ends(v: Version) -> list[datetime]:
    """The times the version stops being served: its expiry (unless the sweep demotes it,
    which serves the same text again) and its stated end."""
    ends = [v.valid_to] if v.valid_to is not None else []
    if v.expires_at is not None and v.on_expire != "demote":
        ends.append(v.expires_at)
    return ends


def live(v: Version | None, at: datetime) -> bool:
    """A read at `at` serves the version: standing, and neither expired nor ended."""
    return v is not None and standing(v) and all(at < end for end in _ends(v))


def anonymized(v: Version) -> bool:
    """The expiry sweep's anonymize marker: a shell, not a claim."""
    return is_anonymized(v.content_sha256, v.redaction_reason)


def alive(v: Version | None, at: datetime) -> bool:
    """The version holds a claim a read at `at` serves."""
    return v is not None and live(v, at) and not anonymized(v)


def claim_text(value: str) -> str:
    """The text a stored value holds: a string decoded, any other JSON with sorted keys,
    and text that is no JSON as it is."""
    try:
        decoded = json.loads(value)
    except ValueError:
        return value
    return decoded if isinstance(decoded, str) else json.dumps(decoded, sort_keys=True)


def norm(value: str, memory_type: str, *, dependent: bool) -> str:
    """A stored value as the rule compares it: decoded, on a dependent decision without its
    realized outcome, each run of whitespace one space."""
    text = claim_text(value)
    if dependent and memory_type == SCHEMA_NAME:
        text = premise_text(text)
    return collapse_ws(text)


VersionRef = tuple[tuple[str, str, str, str], int]


def version_ref(v: Version) -> VersionRef:
    """The identity, key and version that address one stored version."""
    return (v.identity, v.version)


@dataclass
class SameClaims:
    """Whether two versions hold one claim: equal hashes; or either redacted (a privacy
    action, not a change of claim); else equal `norm` texts. `texts` holds the stored values
    read so far; a comparison that needs one not read answers False and lists the version
    in `missing`, for the caller to read and compare again."""

    texts: dict[VersionRef, str] = field(default_factory=dict)
    missing: set[VersionRef] = field(default_factory=set)

    def __call__(self, a: Version, b: Version, *, dependent: bool = False) -> bool:
        if a.content_sha256 == b.content_sha256:
            return True
        if (a.redacted_at is not None and not anonymized(a)) or (
            b.redacted_at is not None and not anonymized(b)
        ):
            return True
        ta, tb = self.texts.get(version_ref(a)), self.texts.get(version_ref(b))
        if ta is None or tb is None:
            self.missing.update(version_ref(v) for v, t in ((a, ta), (b, tb)) if t is None)
            return False
        return norm(ta, a.memory_type, dependent=dependent) == norm(
            tb, b.memory_type, dependent=dependent
        )


def lineage(
    states: Sequence[Version], by_key: Mapping[str, Mapping[str, Sequence[Version]]]
) -> list[Version]:
    """A row's states with a moved row's history in front: from its first version carrying
    a move marker on, prefixed with the source row's states dated before that version
    (read at the source's key in `by_key`, by key then memory id), up to `LINEAGE_HOPS`
    sources. Versions before the marker belong to an ended earlier life of the key."""
    out = list(states)
    for _ in range(LINEAGE_HOPS):
        marked = next((i for i, v in enumerate(out) if v.moved_from), None)
        if marked is None:
            break
        mark = out[marked]
        source_id, source_key = mark.moved_from or ("", "")
        before = [
            v
            for v in by_key.get(source_key, {}).get(source_id, ())
            if v.stamped_at < mark.stamped_at
        ]
        out = before + [replace(mark, moved_from=None), *out[marked + 1 :]]
    return out


def moved_out(states: Sequence[Version]) -> str:
    """The id of the row a departed row names in `duplicate_of`, where a move retired it
    for the row it wrote, or a dedup for a canonical; "" for a row still standing."""
    head = states[-1]
    return "" if standing(head) else head.duplicate_of


def rows_at(
    key: str, by_key: Mapping[str, Mapping[str, Sequence[Version]]]
) -> dict[str, list[Version]]:
    """The rows an edge into `key` rests on, by memory id, each with its history across
    moves (`lineage`): every row at `key`, a row moved out of the key standing as the row
    the move wrote, under its new key, through up to `LINEAGE_HOPS` moves. A move is a
    departed row's `duplicate_of` naming a row whose marker names it back; a dedup's is
    not, and reads as the row leaving."""
    by_id = {mid: states for rows in by_key.values() for mid, states in rows.items()}
    out: dict[str, list[Version]] = {}
    for states in by_key.get(key, {}).values():
        row = states
        for _ in range(LINEAGE_HOPS):
            dest = by_id.get(moved_out(row), ())
            if not any(v.moved_from == (row[-1].memory_id, row[-1].memory_key) for v in dest):
                break
            row = dest
        out[row[-1].memory_id] = lineage(row, by_key)
    return out


def content_run(
    states: Sequence[Version], same: SameClaims, *, dependent: bool, cut: bool = False
) -> list[Version] | None:
    """The newest state and, newest first, the states before it that hold the same claim
    without a break: a tags-only, whitespace-only or (on a dependent decision)
    outcome-only version continues the run. None when the run reaches the oldest state
    and the list was `cut`: an older version may hold the same claim."""
    if not states:
        return None
    head = states[-1]
    run = [head]
    for v in reversed(states[:-1]):
        if not standing(v) or not same(v, head, dependent=dependent):
            return run
        run.append(v)
    return None if cut else run


def _end_of_second(t: datetime) -> datetime:
    """The last tick of the second holding `t`. The edge's write and `verified_at` are
    stored to the second and event times to the microsecond, so a stored second reads as
    its end: a change in that second counts as seen."""
    return t.replace(microsecond=0) + _SECOND - _TICK


def reference_time(edge: Edge, run: Sequence[Version]) -> datetime:
    """`T`: the latest of the edge's write, the first write of the dependent's current
    claim, and its current attestation (a confirmed one, over any version of that claim;
    across a move, the source row's). The write and the attestation are each taken at the
    end of their second."""
    head = run[0]
    source = next((v for v in run if v.memory_id != head.memory_id), None)
    hashes = {v.content_sha256 for v in run}
    attested = EPOCH
    for v in (head, source):
        if v is None or v.verified_at is None:
            continue
        if any(
            verification_state(v.verified_by, v.verified_sha256, h) in CONFIRMED_STATES
            for h in hashes
        ):
            attested = max(attested, _end_of_second(v.verified_at))
    return max(_end_of_second(edge.written_at), run[-1].at, attested)


def _state_at(states: Sequence[Version], at: datetime) -> Version | None:
    """The newest state with an event time at or before `at`."""
    found = None
    for v in states:
        if v.at > at:
            break
        found = v
    return found


def changes(
    edge: Edge,
    since: datetime,
    rows: Mapping[str, Sequence[Version]],
    same: SameClaims,
    now: datetime,
    *,
    corrections: Mapping[str, Sequence[Version]] | None = None,
    cut: Collection[str] = (),
) -> list[Change] | None:
    """The changes, on `edge`, of the upstream rows in `rows` (memory id → its states in
    version order, each with its event time) between the reference time `since` and
    `now`. None when a row whose list was `cut` may hide its state at `since`.

    A key with no history at `since` is compared from its first write, which raises
    nothing (a decision recorded before the fact it rests on). A row live then and live
    now is compared by claim, and a later `memory.amend` correction of it reads
    `revised`. A row live now that was not live then is `revised` unless a row live then
    held its claim. A row live then and gone now is `expired`, `superseded` or `retired`
    by how it left: walking back from its last live span, a lapse inside that span is an
    expiry (the sweep's later tombstone or anonymize marker changes nothing), else the
    next version is a supersession or a retirement, naming what replaced it."""
    rows = {mid: vs for mid, vs in rows.items() if vs}
    if not rows:
        return []
    if any(rows[mid][0].at > since for mid in cut if mid in rows):
        return None
    first = min(vs[0].at for vs in rows.values())
    t = since if first <= since else first
    at_t = {mid: _state_at(states, t) for mid, states in rows.items()}
    then = [a for a in at_t.values() if a is not None and alive(a, t)]
    out: list[Change] = []
    for mid, states in rows.items():
        a, b = at_t[mid], states[-1]
        if a is None or not alive(a, t):
            if alive(b, now) and not any(same(b, c) for c in then):
                out.append(_revised(edge, states, same, None))
            continue
        if alive(b, now):
            if not same(a, b):
                out.append(_revised(edge, states, same, a))
            elif fix := max(
                (c for c in (corrections or {}).get(mid, ()) if t < c.stamped_at <= now),
                key=lambda c: c.stamped_at,
                default=None,
            ):
                out.append(Change(edge, b, "revised", fix.stamped_at, fix.actor, a))
            continue
        out.append(_departure(edge, states, a, t, now))
    return out


def _revised(
    edge: Edge, states: Sequence[Version], same: SameClaims, then: Version | None
) -> Change:
    """The row now holds another claim: dated by, and naming the writer of, the first
    version of its current claim."""
    start = (content_run(states, same, dependent=False) or [states[-1]])[-1]
    return Change(edge, states[-1], "revised", start.at, start.actor, then)


def _departure(
    edge: Edge, states: Sequence[Version], then: Version | None, t: datetime, now: datetime
) -> Change:
    """How a row live at `t` and gone now left: the last span (a state from its event time,
    or from `t` for the first, to the next state's) whose state was live at its start
    ended in a lapse (`expired`), else in the next state (`superseded` or `retired`)."""
    first = next(i for i, v in enumerate(states) if v is then)
    spans = [
        (v, max(v.at, t), states[i + 1].at if i + 1 < len(states) else now)
        for i, v in enumerate(states[first:], start=first)
    ]
    # `then`'s span is live at its start, and the last span is not live at `now`: a last
    # live span that is the last span ends in a lapse.
    last = max(i for i, (v, start, _) in enumerate(spans) if alive(v, start))
    v, start, end = spans[last]
    lapse = min((e for e in _ends(v) if start < e <= end), default=None)
    if lapse is not None:
        return Change(edge, states[-1], "expired", lapse, None, then)
    leave = spans[last + 1][0]
    return Change(
        edge,
        states[-1],
        "superseded" if leave.status == "superseded" else "retired",
        leave.at,
        None,
        then,
        successor_id=leave.superseded_by or leave.duplicate_of,
    )
