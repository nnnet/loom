"""The one read-time identity helper: which stored entity names a read treats as one entity.

Every read that matches entity names (facts.*, memory.timeline, memory.related, search)
resolves the names it was asked through `resolve` (one namespace) or `resolve_many`
(several), and matches each name's cluster: the alias map's joins combined with the
decisions people made (`server.memory.domain.entity_identity`). A read that ranks names
(outline hubs, summary top entities, the taxonomy) resolves the stored names it ranked
(`resolve_stored`) and sums them per cluster (`per_cluster`); a reader that maps every
name of a namespace (the communities pass, `loom entity-export`, `memory.consolidate`)
reads the namespace's whole identity (`namespace_mapping`). Nothing is kept between
reads.

A gather reads in rounds: the forward map rows, the members (through the map's
`by_canonical` projection), the decisions and the degree of the round's new names, all
concurrently. Canonicals, members and `same` partners add names; rounds repeat until no
name is new, or until `NAME_CAP` added names or `ROUNDS` cut the gather (`capped`).

Read-your-writes: `entity.decide` lands its namespace's identity key before its rows. A
gather reads the keys of its namespaces beside its first round; a namespace whose key
landed within `ch_read_your_writes_window_s` reads its first round's decisions again, and
every later round's, with sequential consistency. A read that asked no name reads its key
beside its first far-side read instead (`hidden_among`). Map rows are always read
plainly.

Each slice is scaled by `latency_budget_multiplier`, as op budgets are. A read error or a
slice that runs out answers names as written and notes `identity_unavailable`; it never
fails the read."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Final

from server.core import namespace_write_marks
from server.core.ch import get_client, plain_reads, sequential_reads, statement_timeout
from server.core.ch_params import chunks, fitting
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_identity import IdentityDecisionRef, IdentityEntry
from server.memory.domain.entity_identity import (
    PERSON_KINDS,
    READABLE_CAP,
    Cluster,
    Decision,
    Facts,
    MapRow,
    clusters,
    decisions,
)
from server.memory.domain.graph_quality import entity_spellings
from server.memory.store import entity_identity as store
from server.memory.store import read_your_writes_enabled
from server.memory.store.entities import held_entity_spellings
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# not a setting: names one gather adds to the names it was asked
NAME_CAP: Final = 1024
# not a setting: gather rounds; a `same` chain costs one round a hop
ROUNDS: Final = 8
# not a setting: the ceiling a healthy gather fits; `latency_budget_multiplier` scales it
SLICE_S: Final = 0.050
# The slice once a namespace's identity key is in the window, whose decision reads are
# sequential: one more round trip each, about 10 ms on a replicated store.
# not a setting: `latency_budget_multiplier` scales it
SLICE_FRESH_S: Final = 0.100
# not a setting: a strict read's slice (`entity.decide`)
SLICE_DECIDE_S: Final = 0.150
# not a setting: the stored names an identity entry lists
MEMBERS_USED: Final = 10
# not a setting: how many names an aggregate ranks per entry it answers, so the members of
# its clusters ranked below the answer still add to them (`per_cluster`)
RANKED_PER_LISTED: Final = 3


def _scaled(slice_s: float) -> float:
    """A slice scaled as the deployment scales op budgets: a ClickHouse across a WAN needs
    more than a local round trip."""
    return slice_s * settings.latency_budget_multiplier


class IdentityUnavailable(Exception):
    """A strict identity read failed or ran out of time: no check may run on a partial
    view."""


@dataclass(frozen=True, slots=True)
class EntityIdentity:
    """One namespace's identity as a read resolved it. `asked` and `extracted` are the
    canonical forms of the names the caller asked and of the names the server found in
    its text; `by_name` holds the cluster of every gathered name. A degraded identity
    knows no cluster: each name answers as written."""

    org: str
    namespace: str
    asked: tuple[str, ...] = ()
    extracted: tuple[str, ...] = ()
    facts: Facts = field(default_factory=Facts)
    by_name: Mapping[str, Cluster] = field(default_factory=dict)
    # The names whose rows and decisions a round read.
    read: frozenset[str] = frozenset()
    # Whether decisions are read with sequential consistency; None when no read of the
    # identity key set it (no name was asked): `widen` and `hidden_among` then read the
    # key beside their own first statement.
    sequential: bool | None = None
    degraded: bool = False

    @property
    def capped(self) -> bool:
        return self.facts.capped

    def names_for(self, name: str) -> tuple[str, ...]:
        """The stored names a read matches for the stored name `name`: its cluster's,
        `name` first, hidden ones left out, at most `READABLE_CAP`; none when `name` is
        hidden; `(name,)` when it was not gathered."""
        return self._names(name)[:READABLE_CAP]

    def _names(self, name: str) -> tuple[str, ...]:
        cluster = self.by_name.get(name)
        if cluster is None:
            return (name,)
        if name in cluster.hidden:
            return ()
        return (name, *(n for n in cluster.readable(cap=len(cluster.names)) if n != name))

    def _matching(self, raw: str) -> tuple[str, ...]:
        spellings = entity_spellings(raw)
        if not spellings or self.hidden(spellings[0]):
            return ()
        return tuple(dict.fromkeys(n for s in spellings for n in self._names(s)))

    def matching(self, raw: str) -> tuple[str, ...]:
        """The stored names a read matches for the asked name `raw`: the clusters of
        every spelling a stored node can have for it (`entity_spellings`), its canonical
        form first; none when that form is hidden or `raw` has none. At most
        `READABLE_CAP`, and what one bound parameter carries (`ch_params.fitting`)."""
        return tuple(fitting(self._matching(raw)[:READABLE_CAP]))

    def cut_short(self, raw: str) -> bool:
        """Whether a bound left names out of `matching(raw)`: the gather's, the cap, or
        one bound parameter."""
        return self.capped or len(self.matching(raw)) < len(self._matching(raw))

    def display(self, stored: str) -> str:
        cluster = self.by_name.get(stored)
        return cluster.display_name if cluster else stored

    def hidden(self, stored: str) -> bool:
        """Whether a person hides `stored`; gathered names only (`hidden_among` reads
        the others)."""
        cluster = self.by_name.get(stored)
        return cluster is not None and stored in cluster.hidden

    def widened(self, raw: str) -> bool:
        """Whether the identity matches more than the spellings of `raw`."""
        return any(len(self.names_for(s)) > 1 for s in entity_spellings(raw))

    def via(self, raw: str, matched: Iterable[str]) -> str | None:
        """The stored name a row naming `matched` was matched through for the asked
        name `raw`, when it is none of `raw`'s own spellings (`entity_via`)."""
        held = set(matched)
        if held.intersection(entity_spellings(raw)):
            return None
        return next((n for n in self.matching(raw) if n in held), None)

    def _stored(self, name: str) -> bool:
        """Whether the gather knows a stored node holds `name`: it has a map row or a
        co-occurrence, or shares a cluster with another name. A name a person's `same`
        joined counts before any row holds it. A spelling `matching` adds that none holds
        fails all three."""
        cluster = self.by_name.get(name)
        return (
            (cluster is not None and len(cluster.names) > 1)
            or name in self.facts.forward
            or name in self.facts.degree
        )

    def block(
        self,
        *,
        scope: ReadFilters | None = None,
        matched: Iterable[str] = (),
        bound: Iterable[str] | None = None,
        namespace: str | None = None,
    ) -> list[IdentityEntry]:
        """One entry for each asked name the identity widened or hides, and each
        extracted one it hides. An entry lists the names of `matching` a stored node
        holds: for a search, the names its legs bound (`bound`, from `search_names`); for
        another read, the names its own rows matched (`matched`) and the ones `_stored`
        knows of. Under a narrowed read scope an entry names only the asked name and the
        names in `matched`, and shows the asked name: the cluster's other names come from
        the whole namespace."""
        narrowed = scope is not None and scope.narrowed
        seen = set(matched)
        bound_names = None if bound is None else set(bound)

        def listed(n: str) -> bool:
            if bound_names is not None:
                return n in bound_names
            return n in seen or self._stored(n)

        entries: list[IdentityEntry] = []
        for name in (*self.asked, *self.extracted):
            cluster = self.by_name.get(name)
            if cluster is None:
                continue
            if name in cluster.hidden:
                entries.append(
                    IdentityEntry(
                        asked=name,
                        namespace=namespace,
                        display_name=name,
                        members_used=[name],
                        members_total=1,
                        hidden=True,
                        decision=_ref(cluster.hidden[name]),
                    )
                )
                continue
            if name in self.extracted or not self.widened(name):
                continue
            names = tuple(n for n in self.matching(name) if n == name or listed(n))
            if narrowed:
                names = tuple(n for n in names if n == name or n in seen)
                if len(names) < 2:
                    continue
            entries.append(
                IdentityEntry(
                    asked=name,
                    namespace=namespace,
                    display_name=name if narrowed else cluster.display_name,
                    members_used=list(names[:MEMBERS_USED]),
                    members_total=len(names),
                    decision=_ref(cluster.same) if cluster.same else None,
                )
            )
        return entries


def note_capped(op: str, identity: EntityIdentity, asked: Iterable[str]) -> None:
    """Note `identity_capped` when a bound left out names of an asked name's cluster: a
    name-matching read then matched part of it."""
    if any(identity.cut_short(raw) for raw in asked):
        degradations.partial(op, "identity_capped")


def _ref(d: Decision) -> IdentityDecisionRef:
    return IdentityDecisionRef(
        decision_id=d.decision_id,
        decision="same" if d.kind == "same" else "not_entity",
        actor=d.actor,
        decided_at=d.decided_at,
    )


@dataclass
class _Reads:
    """The statements of one namespace's identity read. Each splits the list it binds
    into chunks that fit one form field (`ch_params.chunks`) and runs them concurrently;
    every statement's server-side bound is what is left of the read's deadline."""

    ch: Any
    org: str
    namespace: str
    deadline: Callable[[], float | None]
    # Every statement sequential (`entity.decide`'s read), map reads included.
    strict: bool = False

    async def _each(
        self, read: Callable[..., Awaitable[Any]], names: Sequence[str], sequential: bool
    ) -> list[Any]:
        if not names:
            return []
        when = self.deadline()
        assert when is not None  # every identity read runs under a timeout that has one
        left = when - asyncio.get_running_loop().time()
        with (
            sequential_reads() if sequential or self.strict else plain_reads(),
            statement_timeout(max(left, 0.001)),
        ):
            return await asyncio.gather(*(read(part) for part in chunks(sorted(names))))

    async def forward(self, names: Sequence[str]) -> dict[str, MapRow]:
        def read(part: list[str]) -> Awaitable[dict[str, MapRow]]:
            return store.map_rows(self.ch, org=self.org, namespace=self.namespace, names=part)

        out: dict[str, MapRow] = {}
        for found in await self._each(read, names, sequential=False):
            out.update(found)
        return out

    async def members(self, heads: Sequence[str]) -> tuple[dict[str, list[str]], set[str]]:
        def read(part: list[str]) -> Awaitable[tuple[dict[str, list[str]], set[str]]]:
            return store.members_of(self.ch, org=self.org, namespace=self.namespace, heads=part)

        members: dict[str, list[str]] = {}
        capped: set[str] = set()
        for found, cut in await self._each(read, heads, sequential=False):
            members.update(found)
            capped |= cut
        return members, capped

    async def decisions(
        self, names: Sequence[str], *, sequential: bool, kinds: Sequence[str] = PERSON_KINDS
    ) -> list[Decision]:
        def read(part: list[str]) -> Awaitable[list[store.DecisionRow]]:
            return store.decisions_naming(
                self.ch, org=self.org, namespace=self.namespace, names=part, kinds=kinds
            )

        return [r.decision() for rows in await self._each(read, names, sequential) for r in rows]

    async def degree(self, names: Sequence[str]) -> dict[str, int]:
        def read(part: list[str]) -> Awaitable[dict[str, int]]:
            return store.degree(self.ch, org=self.org, namespace=self.namespace, names=part)

        out: dict[str, int] = {}
        for found in await self._each(read, names, sequential=False):
            out.update(found)
        return out

    async def hidden(self, names: Sequence[str], *, sequential: bool) -> set[str]:
        def read(part: list[str]) -> Awaitable[set[str]]:
            return store.hidden_names(self.ch, org=self.org, namespace=self.namespace, names=part)

        return set().union(*await self._each(read, names, sequential))


@dataclass
class _Gather:
    """What one namespace's gather has read so far."""

    names: set[str]
    read: set[str] = field(default_factory=set)
    heads_read: set[str] = field(default_factory=set)
    forward: dict[str, MapRow] = field(default_factory=dict)
    members: dict[str, list[str]] = field(default_factory=dict)
    fetched: list[Decision] = field(default_factory=list)
    degree: dict[str, int] = field(default_factory=dict)
    capped: bool = False
    sequential: bool = False

    @classmethod
    def of(cls, identity: EntityIdentity) -> _Gather:
        facts = identity.facts
        return cls(
            names=set(identity.by_name),
            read=set(identity.read),
            heads_read=set(identity.read),
            forward=dict(facts.forward),
            members={h: list(m) for h, m in facts.members.items()},
            fetched=list(facts.decisions.ordered),
            degree=dict(facts.degree),
            capped=facts.capped,
            sequential=bool(identity.sequential),
        )

    async def round(
        self,
        reads: _Reads,
        need: Sequence[str],
        *,
        in_window: Callable[[], Awaitable[bool]] | None = None,
    ) -> None:
        """Read the forward rows, decisions and degree of `need`, and the members of
        `need` and of the heads seen and not read yet. `in_window`, on the first round,
        answers whether the namespace's identity key is in the window once the round's
        reads are done; the key read ran beside them, so the round never waits for it
        to start."""
        heads = sorted((set(need) | {r.canonical for r in self.forward.values()}) - self.heads_read)
        fwd, (mem, capped_heads), dec, deg = await asyncio.gather(
            reads.forward(need),
            reads.members(heads),
            reads.decisions(need, sequential=self.sequential),
            reads.degree(need),
        )
        if in_window is not None and not self.sequential and await in_window():
            # A decision landed within the window, maybe on another replica: this
            # round's decisions are read again, and every later round's, sequentially.
            self.sequential = True
            dec = await reads.decisions(need, sequential=True)
        self.read.update(need)
        self.heads_read.update(heads)
        self.forward.update(fwd)
        self.members.update(mem)
        self.fetched.extend(dec)
        self.degree.update(deg)
        self.capped |= bool(capped_heads)
        self.names.update(r.canonical for r in fwd.values())
        self.names.update(m for names in mem.values() for m in names)
        self.names.update(n for d in dec if d.kind == "same" for n in d.names())

    async def rounds(
        self,
        reads: _Reads,
        *,
        added_from: int,
        in_window: Callable[[], Awaitable[bool]] | None,
    ) -> None:
        """Rounds until no name is new, or until `ROUNDS` rounds or `NAME_CAP` names added
        to the first `added_from` cut the gather; then the closing read."""
        for rnd in range(ROUNDS + 1):
            need = sorted(self.names - self.read)
            if not need:
                break
            if rnd == ROUNDS:
                self.capped = True
                break
            await self.round(reads, need, in_window=in_window if rnd == 0 else None)
            if len(self.names) > added_from + NAME_CAP:
                self.capped = True
                break
        await self.close(reads)

    async def close(self, reads: _Reads) -> None:
        """The `not_entity` decisions and the degree of the names no round read, so
        every gathered name's hidden state is known."""
        closing = sorted(self.names - self.read)
        if not closing:
            return
        dec, deg = await asyncio.gather(
            reads.decisions(closing, sequential=self.sequential, kinds=("not_entity",)),
            reads.degree(closing),
        )
        self.fetched.extend(dec)
        self.degree.update(deg)

    def identity(
        self, org: str, namespace: str, asked: tuple[str, ...], extracted: tuple[str, ...]
    ) -> EntityIdentity:
        facts = Facts(
            forward=self.forward,
            members=self.members,
            decisions=decisions(self.fetched),
            degree=self.degree,
            capped=self.capped,
        )
        return EntityIdentity(
            org=org,
            namespace=namespace,
            asked=asked,
            extracted=extracted,
            facts=facts,
            by_name=clusters(facts, sorted(self.names)),
            read=frozenset(self.read),
            sequential=self.sequential,
        )


def _canonical(names: Iterable[str]) -> tuple[tuple[str, ...], list[str]]:
    """(the canonical forms of `names`, every spelling of them), each once."""
    spelled = [s for s in (entity_spellings(n) for n in names) if s]
    canonical = tuple(dict.fromkeys(s[0] for s in spelled))
    return canonical, list(dict.fromkeys(x for s in spelled for x in s))


async def resolve(
    org: str,
    namespace: str,
    asked: Sequence[str],
    *,
    extracted: Sequence[str] = (),
    strict: bool = False,
    op: str,
    ch: Any = None,
) -> EntityIdentity:
    """The identity of `namespace` for the asked names (as the caller gave them) and the
    names the server extracted from text (`resolve_many`)."""
    found = await resolve_many(
        org, [namespace], asked, extracted=extracted, strict=strict, op=op, ch=ch
    )
    return found[namespace]


async def resolve_many(
    org: str,
    namespaces: Sequence[str],
    asked: Sequence[str],
    *,
    extracted: Sequence[str] = (),
    strict: bool = False,
    op: str,
    ch: Any = None,
) -> dict[str, EntityIdentity]:
    """Each namespace's identity for the same names, every namespace concurrently under
    one deadline (`SLICE_S`). With no name nothing is read: the identity's mode is read
    by `hidden_among`, beside its own statement. `strict` reads everything with
    sequential consistency under `SLICE_DECIDE_S` and raises `IdentityUnavailable`
    instead of degrading."""
    asked_c, asked_s = _canonical(asked)
    extracted_c, extracted_s = _canonical(extracted)
    extracted_c = tuple(n for n in extracted_c if n not in asked_c)
    start = list(dict.fromkeys([*asked_s, *extracted_s]))
    return await _gathered(
        org,
        namespaces,
        start,
        asked_c,
        extracted_c,
        strict=strict,
        slice_s=SLICE_DECIDE_S if strict else SLICE_S,
        op=op,
        ch=ch,
    )


async def resolve_stored(
    org: str,
    namespace: str,
    names: Sequence[str],
    *,
    slice_s: float = SLICE_S,
    strict: bool = False,
    op: str,
    ch: Any = None,
) -> EntityIdentity:
    """The identity of stored names, each gathered as it is stored and in no other
    spelling: the names an aggregate ranked (`per_cluster`), the matches of a name
    prefix, the names a decision names. None of them is asked, so the identity lists no
    entry. `strict` reads as `resolve_many` does."""
    start = list(dict.fromkeys(n for n in names if n))
    found = await _gathered(
        org,
        [namespace],
        start,
        (),
        (),
        strict=strict,
        slice_s=SLICE_DECIDE_S if strict else slice_s,
        op=op,
        ch=ch,
    )
    return found[namespace]


def per_cluster(
    identity: EntityIdentity, counted: Iterable[tuple[str, int]], limit: int
) -> list[tuple[str, int]]:
    """`counted` (a stored name and its count) summed per cluster under the cluster's
    display name, hidden names left out: the `limit` largest, then by name. A member
    `counted` does not hold adds nothing, so an aggregate ranks `RANKED_PER_LISTED` times
    the names it answers before it sums them."""
    totals: dict[str, int] = {}
    for name, n in counted:
        if not identity.hidden(name):
            display = identity.display(name)
            totals[display] = totals.get(display, 0) + n
    return sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]


async def _gathered(
    org: str,
    namespaces: Sequence[str],
    start: list[str],
    asked_c: tuple[str, ...],
    extracted_c: tuple[str, ...],
    *,
    strict: bool,
    slice_s: float,
    op: str,
    ch: Any,
) -> dict[str, EntityIdentity]:
    """Each namespace's gather from the stored names `start`, under one `slice_s`
    deadline (`resolve_many`)."""
    ch = ch or get_client()
    namespaces = list(dict.fromkeys(namespaces))
    if not start and not strict:
        # Nothing to gather: a far-side read reads the identity key beside its own.
        return {ns: EntityIdentity(org, ns, asked_c, extracted_c) for ns in namespaces}
    keys = None if strict else _keys_read(org, namespaces, ch)
    timeout = _deadline(slice_s, keys)

    async def one(namespace: str) -> EntityIdentity:
        reads = _Reads(ch, org, namespace, timeout.when, strict=strict)
        gather = _Gather(names=set(start), sequential=strict)
        window = None if keys is None else partial(_in_window, keys, namespace)
        await gather.rounds(reads, added_from=len(start), in_window=window)
        return gather.identity(org, namespace, asked_c, extracted_c)

    try:
        async with timeout:
            found = await asyncio.gather(*(one(ns) for ns in namespaces))
    except Exception as e:  # re-raised under strict; else names as written, never a failed read
        if strict:
            raise IdentityUnavailable(type(e).__name__) from e
        degradations.partial(op, "identity_unavailable", e)
        log.warning("%s: identity unread (%s); names as written", op, type(e).__name__)
        return {
            ns: EntityIdentity(org, ns, asked_c, extracted_c, degraded=True) for ns in namespaces
        }
    finally:
        _drop(keys)
    return dict(zip(namespaces, found, strict=True))


def _keys_read(org: str, namespaces: Sequence[str], ch: Any) -> asyncio.Task[frozenset[str]] | None:
    """The read of the namespaces' identity keys, started now; None with read-your-writes
    off, where decisions are always read plainly."""
    if not read_your_writes_enabled():
        return None
    return asyncio.ensure_future(
        namespace_write_marks.identity_keys_within(
            org, list(namespaces), float(settings.ch_read_your_writes_window_s), ch=ch
        )
    )


async def _in_window(keys: asyncio.Task[frozenset[str]], namespace: str) -> bool:
    """Whether `namespace`'s identity key landed within the window (an unread key counts
    as in it)."""
    try:
        return namespace in await keys
    except Exception as e:  # noqa: BLE001 — an unread key counts as in the window
        log.debug("identity keys unread: %s", type(e).__name__)
        return True


def _drop(keys: asyncio.Task[frozenset[str]] | None) -> None:
    """Cancel a key read the read no longer waits for."""
    if keys is not None and not keys.done():
        keys.cancel()


def _deadline(slice_s: float, keys: asyncio.Task[frozenset[str]] | None) -> asyncio.Timeout:
    """A timeout `slice_s` (scaled) from now, moved to the fresh slice once `keys` answers
    that a key is in the window (`_fresh_in_window`)."""
    began = asyncio.get_running_loop().time()
    timeout = asyncio.timeout_at(began + _scaled(slice_s))
    if keys is not None:
        keys.add_done_callback(partial(_fresh_in_window, timeout, began + _scaled(SLICE_FRESH_S)))
    return timeout


def _fresh_in_window(
    timeout: asyncio.Timeout, fresh: float, keys: asyncio.Task[frozenset[str]]
) -> None:
    """Move the read's deadline to `fresh` the moment the key read answers that a
    namespace's key landed within the window, or fails (an unread key counts as in it),
    not once the first round's other reads are done."""
    if keys.cancelled() or (keys.exception() is None and not keys.result()):
        return
    when = timeout.when()
    if when is not None and when < fresh:
        with contextlib.suppress(RuntimeError):  # the read ended before the key answered
            timeout.reschedule(fresh)


def _more(
    identity: EntityIdentity, ch: Any
) -> tuple[asyncio.Timeout, asyncio.Task[frozenset[str]] | None]:
    """The timeout of one more read for `identity`, and the key read started beside it
    when no read set the identity's mode. The slice is the fresh one when decisions are
    read sequentially, since each sequential statement adds a round trip."""
    keys = (
        None
        if identity.sequential is not None
        else _keys_read(identity.org, [identity.namespace], ch)
    )
    return _deadline(SLICE_FRESH_S if identity.sequential else SLICE_S, keys), keys


async def widen(
    identity: EntityIdentity, names: Iterable[str], *, op: str, ch: Any = None
) -> EntityIdentity:
    """`identity` with the rounds that gather those of `names` it did not gather, until
    no name is new, so each name brings its whole cluster: a walk's frontier, hop by hop.
    A failed or slow read notes `identity_unavailable` and answers `identity` as it was."""
    if identity.degraded:
        return identity
    need = {n for n in names if n} - identity.read
    if not need:
        return identity
    ch = ch or get_client()
    gather = _Gather.of(identity)
    gather.names.update(need)
    timeout, keys = _more(identity, ch)
    window = None if keys is None else partial(_in_window, keys, identity.namespace)
    try:
        async with timeout:
            reads = _Reads(ch, identity.org, identity.namespace, timeout.when)
            await gather.rounds(reads, added_from=len(gather.names), in_window=window)
    except Exception as e:  # noqa: BLE001 — a frontier read never fails the walk
        degradations.partial(op, "identity_unavailable", e)
        return identity
    finally:
        _drop(keys)
    return gather.identity(identity.org, identity.namespace, identity.asked, identity.extracted)


async def hidden_among(
    identity: EntityIdentity,
    names: Iterable[str],
    *,
    op: str,
    ch: Any = None,
    strict: bool = False,
) -> frozenset[str]:
    """Those of `names` a person hides: the far side of a read, read for the names its
    gather did not reach in the identity's consistency mode. An identity no key read set
    reads its key beside the names, and the names again sequentially when the key is in
    the window. A failed read hides nothing and notes `identity_unavailable`; under
    `strict` it raises `IdentityUnavailable` instead."""
    wanted = {n for n in names if n}
    known = {n for n in wanted if identity.hidden(n)}
    unknown = sorted(n for n in wanted if n not in identity.by_name)
    if identity.degraded or not unknown:
        return frozenset(known)
    ch = ch or get_client()
    timeout, keys = _more(identity, ch)
    try:
        async with timeout:
            reads = _Reads(ch, identity.org, identity.namespace, timeout.when)
            found = await reads.hidden(unknown, sequential=bool(identity.sequential))
            if keys is not None and await _in_window(keys, identity.namespace):
                found = await reads.hidden(unknown, sequential=True)
    except Exception as e:  # re-raised under strict; else an unread far side hides nothing
        if strict:
            raise IdentityUnavailable(type(e).__name__) from e
        degradations.partial(op, "identity_unavailable", e)
        return frozenset(known)
    finally:
        _drop(keys)
    return frozenset(known | found)


async def decisions_in_window(org: str, namespace: str, *, ch: Any = None) -> bool:
    """Whether a read of `namespace`'s decisions reads with sequential consistency: its
    identity key landed within the window, or could not be read. False with
    read-your-writes off. One Keeper read."""
    keys = _keys_read(org, [namespace], ch or get_client())
    return keys is not None and await _in_window(keys, namespace)


async def _fresh[T](org: str, namespace: str, read: Callable[[], Awaitable[T]], ch: Any) -> T:
    """`read()` plainly, beside the read of the namespace's identity key, and again with
    sequential consistency when the key landed within the window or could not be read:
    what a read gets after `entity.decide` answered, on any replica."""
    keys = _keys_read(org, [namespace], ch)
    try:
        with plain_reads():
            found = await read()
        if keys is not None and await _in_window(keys, namespace):
            with sequential_reads():
                found = await read()
    finally:
        _drop(keys)
    return found


async def memo_versions(org: str, namespace: str, *, ch: Any = None) -> tuple[int, int, int] | None:
    """The key of `namespace.taxonomy`'s memo: the namespace's newest memory, map and
    decision versions, so a decision, a revoke or a join misses the memo on every process
    as a memory write does. None when the read fails or the namespace holds no memory:
    then nothing is remembered."""
    ch = ch or get_client()
    try:
        versions = await _fresh(
            org, namespace, partial(store.taxonomy_versions, ch, org=org, namespace=namespace), ch
        )
    except Exception as e:  # noqa: BLE001 — the memo is an optimisation: no key keeps nothing
        log.debug("namespace.taxonomy: memo versions unread: %s", type(e).__name__)
        return None
    return versions if versions[0] else None


async def namespace_mapping(org: str, namespace: str, *, ch: Any = None) -> EntityIdentity:
    """The whole namespace's identity, for a reader that maps every name it holds (the
    communities pass, `loom entity-export`, `memory.consolidate`): every join of the map
    and every decision in force, the decisions read as `memo_versions` reads, with the
    degree of the names they name. A name neither names is its own entity. Raises when a
    read fails."""
    ch = ch or get_client()

    async def made() -> list[store.DecisionRow]:
        return await store.namespace_decisions(ch, org=org, namespace=namespace)

    with plain_reads():
        joins, rows = await asyncio.gather(
            store.namespace_joins(ch, org=org, namespace=namespace),
            _fresh(org, namespace, made, ch),
        )
        fetched = [r.decision() for r in rows]
        names = sorted(
            {
                *joins,
                *(r.canonical for r in joins.values()),
                *(n for d in fetched for n in d.names()),
            }
        )
        # One part after the other: a namespace with many joins has more parts than the
        # process's pool has statements.
        degree: dict[str, int] = {}
        for part in chunks(names):
            degree.update(await store.degree(ch, org=org, namespace=namespace, names=part))
    facts = Facts(forward=joins, decisions=decisions(fetched), degree=degree)
    # Tens of thousands of names in the largest namespace: the algebra runs off the loop.
    by_name = await asyncio.to_thread(clusters, facts, names)
    return EntityIdentity(org, namespace, facts=facts, by_name=by_name, read=frozenset(names))


async def search_names(
    org: str,
    namespaces: Sequence[str],
    asked: Sequence[str],
    *,
    extracted: Sequence[str] = (),
    op: str,
    ch: Any = None,
) -> tuple[dict[str, EntityIdentity], dict[str, list[str]]]:
    """Each namespace's identity for a search's names, and the names its legs bind there
    (`_bound`). `asked` is the caller's entity filter; `extracted` are the entities the
    server found in the query, which an identity entry lists only when a person hides
    them."""
    found, drop = await _search_identity(org, namespaces, asked, extracted, op=op, ch=ch)
    raw_names = [*asked, *extracted]
    return found, {ns: _bound(i, raw_names, drop[ns], op) for ns, i in found.items()}


async def term_names(
    org: str, namespace: str, terms: Sequence[str], *, op: str, ch: Any = None
) -> tuple[EntityIdentity, dict[str, list[str]]]:
    """`namespace`'s identity for a computed aggregate's terms, and the names a leg binds
    for each term on its own (`_bound`), from one gather."""
    found, drop = await _search_identity(org, [namespace], terms, (), op=op, ch=ch)
    identity = found[namespace]
    return identity, {t: _bound(identity, [t], drop[namespace], op) for t in terms}


async def _search_identity(
    org: str,
    namespaces: Sequence[str],
    asked: Sequence[str],
    extracted: Sequence[str],
    *,
    op: str,
    ch: Any,
) -> tuple[dict[str, EntityIdentity], dict[str, set[str]]]:
    """Each namespace's identity for a search's names, and the spellings its legs leave
    out there: the ones no map row holds and no searchable row names
    (`held_entity_spellings`). The extraction worker stores entities without mapping
    them, and a spelling no row holds would only dilute the entity boost."""
    ch = ch or get_client()
    found = await resolve_many(org, namespaces, asked, extracted=extracted, op=op, ch=ch)
    raw_names = [*asked, *extracted]

    def unmapped(identity: EntityIdentity) -> set[str]:
        facts = identity.facts
        return {
            s
            for raw in raw_names
            for s in entity_spellings(raw)[1:]
            if s not in facts.forward and s not in facts.members
        }

    loose = set().union(*(unmapped(i) for i in found.values()))
    held: set[str] = set()
    try:
        held = await held_entity_spellings(
            ch, org=org, namespaces=namespaces, spellings=sorted(loose)
        )
    except Exception as e:  # noqa: BLE001 — a failed spelling read keeps the mapped names
        degradations.partial(op, "entity_spellings_dropped", e)
    return found, {ns: unmapped(i) - held for ns, i in found.items()}


def _bound(
    identity: EntityIdentity, raw_names: Sequence[str], drop: set[str], op: str
) -> list[str]:
    """The names a search leg binds for `raw_names` in `identity`: their canonical forms
    first, then the clusters of every spelling of them without `drop`, hidden names left
    out, at most `READABLE_CAP` and one bound parameter (`identity_capped` past that)."""
    canonical = (spelled[0] for raw in raw_names if (spelled := entity_spellings(raw)))
    names = [n for n in canonical if not identity.hidden(n)]
    names += (n for raw in raw_names for n in identity.matching(raw) if n not in drop)
    names = list(dict.fromkeys(names))
    bound = fitting(names[:READABLE_CAP])
    if len(bound) < len(names):
        degradations.partial(op, "identity_capped")
    note_capped(op, identity, raw_names)
    return bound


def visible_names(found: Mapping[str, EntityIdentity]) -> list[str]:
    """The canonical forms of a search's names that some searched namespace does not
    hide. A name hidden in every namespace boosts, seeds and prefers nothing; one hidden
    in some is still left out of those namespaces' bound names (`search_names`)."""
    if not found:
        return []
    first = next(iter(found.values()))
    return [
        n
        for n in (*first.asked, *first.extracted)
        if any(not identity.hidden(n) for identity in found.values())
    ]
