"""Identity on read: which stored entity names a read treats as one entity.

Two layers make a namespace's identity. The machine layer is the alias map
(`loom.entity_canonical_map`): each name points at one canonical name, its head. The person
layer is the decisions people make (`loom.entity_decisions`): `same`, `different` and
`not_entity`. A read combines the two for the names it gathered and nothing else, so no
combined state is stored anywhere and a revoke is exact (docs/architecture/storage-layout.md).

Pure: the reads live in `server.memory.store.entity_identity`, the gather in
`server.memory.app.identity`."""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import lru_cache
from typing import Final, Literal

from server.memory.domain.graph_quality import (
    entity_spellings,
    fold_case,
    identifier_kind,
    identifier_mismatch,
)

# The decisions a person makes; `upgrade_separated` and `pass_summary` rows are the
# one-time pass's and change no read.
PERSON_KINDS: Final = ("same", "different", "not_entity")
# The namespace of the identity tables' deterministic ids (`decision_id`).
NAMESPACE_LOOM: Final = uuid.uuid5(uuid.NAMESPACE_URL, "loom://entity-identity")
# not a setting: chain hops a read follows from a name to its head
HOPS: Final = 3
# not a setting: the names one read binds for a name's cluster (the entity_filter contract)
READABLE_CAP: Final = 256

# Why the identifier gate keeps two names apart.
GateReason = Literal["digit_runs", "file_paths", "urls", "error_names", "identifiers"]
_GATE_REASONS: Final[dict[str, GateReason]] = {
    "file": "file_paths",
    "url": "urls",
    "error": "error_names",
    "commit": "identifiers",
    "version": "identifiers",
}


def gate_reason(mention: str, canonical: str) -> GateReason | None:
    """Why `identifier_mismatch` refuses the pair: the kind of identifier they name two of,
    or `digit_runs` for two plain names whose digit runs differ; None when it allows it."""
    if not identifier_mismatch(mention, canonical):
        return None
    kind = identifier_kind(mention) or identifier_kind(canonical)
    return _GATE_REASONS[kind] if kind else "digit_runs"


@dataclass(frozen=True, slots=True)
class Decision:
    """A person decision in force. `other` is empty for `not_entity`; `keep` names the
    side of a `same` whose name the cluster shows (`entity` or `other`, `other` when
    empty); `actor` is case-folded."""

    decision_id: str
    kind: str
    entity: str
    other: str
    keep: str
    actor: str
    decided_at: datetime

    def names(self) -> tuple[str, ...]:
        return (self.entity, self.other) if self.other else (self.entity,)

    def display(self) -> str:
        return self.entity if self.keep == "entity" else self.other


@dataclass(frozen=True, slots=True)
class Decisions:
    """The decisions one read fetched, each once, in `(decided_at, decision_id)` order;
    `hidden` maps each name a `not_entity` names to its newest one."""

    ordered: tuple[Decision, ...] = ()
    hidden: Mapping[str, Decision] = field(default_factory=dict)


def decisions(rows: Iterable[Decision]) -> Decisions:
    """The fetched decisions deduplicated by id and ordered."""
    unique = {d.decision_id: d for d in rows}
    ordered = tuple(sorted(unique.values(), key=lambda d: (d.decided_at, d.decision_id)))
    return Decisions(ordered, {d.entity: d for d in ordered if d.kind == "not_entity"})


@dataclass(frozen=True, slots=True)
class MapRow:
    """A name's own newest row of the alias map: `mention` points at `canonical`."""

    mention: str
    canonical: str
    strategy: str = ""
    confidence: float = 1.0
    created_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Facts:
    """What a read gathered: `forward` maps a name to its own map row (absent: no join,
    or not read), `members` a head to the members its forward map confirms, `degree` a
    name to its summed co-occurrence degree. `capped` when a bound cut the gather."""

    forward: Mapping[str, MapRow] = field(default_factory=dict)
    members: Mapping[str, Sequence[str]] = field(default_factory=dict)
    decisions: Decisions = field(default_factory=Decisions)
    degree: Mapping[str, int] = field(default_factory=dict)
    capped: bool = False


@dataclass(frozen=True, slots=True)
class Cluster:
    """One effective cluster. `names` holds every gathered stored name of it, hidden
    ones included, the display name first and then by degree; `hidden` maps each hidden
    one to its `not_entity`; `same` is the newest `same` in force inside it."""

    display_name: str
    names: tuple[str, ...]
    hidden: Mapping[str, Decision]
    same: Decision | None

    def readable(self, cap: int = READABLE_CAP) -> tuple[str, ...]:
        """The names a read may match, the display name first, at most `cap`."""
        return tuple(n for n in self.names if n not in self.hidden)[:cap]


def _walk(facts: Facts, name: str, hops: int) -> tuple[list[str], bool]:
    """The names a walk from `name` passes, and whether a cycle ended it: it follows
    forward rows, at most `hops` of them, and stops before a row the identifier gate
    refuses. A walk that meets a name already on it ends at the smallest name of that
    cycle, cut back to that name's place, so every name of a cycle a race left reads one
    head."""
    path = [name]
    for _ in range(hops):
        here = path[-1]
        row = facts.forward.get(here)
        if row is None or row.canonical == here or identifier_mismatch(here, row.canonical):
            break
        if row.canonical in path:
            smallest = min(path[path.index(row.canonical) :])
            return path[: path.index(smallest) + 1], True
        path.append(row.canonical)
    return path, False


def walk_end(facts: Facts, name: str, hops: int = HOPS) -> tuple[str, bool]:
    """The last name of the walk `star` folds back, and whether a cycle ended it (the
    last name is then the cycle's smallest)."""
    path, cycle = _walk(facts, name, hops)
    return path[-1], cycle


def star(facts: Facts, name: str, hops: int = HOPS) -> str:
    """The head a read gives `name`: the walk's last name, folded back so each name
    keeps the head of the name it points at unless the identifier gate refuses that pair,
    and is then its own head. For a walk that ends within `hops`, `star(x)` is `x` or
    `star(next(x))`, so `star(star(x)) == star(x)`."""
    path, _cycle = _walk(facts, name, hops)
    head = path[-1]
    for earlier in reversed(path[:-1]):
        if identifier_mismatch(earlier, head):
            head = earlier
    return head


def cut(facts: Facts, names: Iterable[str]) -> dict[str, str]:
    """Each name's head after the flatten and the person cuts: for each `different`, in
    decision order, whose two names read one head, the side that is not the head leaves
    alone (`other` when `entity` is the head, which keeps its other aliases)."""
    flat = {n: star(facts, n) for n in names}

    def head(name: str) -> str:
        return flat.get(name) or star(facts, name)

    for d in facts.decisions.ordered:
        if d.kind != "different" or head(d.entity) != head(d.other):
            continue
        leaving = d.entity if d.entity != head(d.entity) else d.other
        if leaving in flat:
            flat[leaving] = leaving
    return flat


def clusters(facts: Facts, names: Iterable[str]) -> dict[str, Cluster]:
    """The effective cluster of each of `names`: heads after `cut`, joined by each
    `same` in decision order unless a `different` in force would end inside the union
    (a `different` always wins). Hidden names stay in the structure, so the other
    members of a partly hidden cluster stay one cluster."""
    names = list(dict.fromkeys(names))
    flat = cut(facts, names)
    parent: dict[str, str] = {}
    # The far ends of the `different` decisions of each root's members.
    far: dict[str, list[str]] = {}

    def node(name: str) -> str:
        return flat.get(name, name)

    def find(x: str) -> str:
        root = x
        while parent.get(root, root) != root:
            root = parent[root]
        while parent.get(x, x) != root:
            parent[x], x = root, parent[x]
        return root

    ordered = facts.decisions.ordered
    for d in ordered:
        if d.kind == "different":
            far.setdefault(node(d.entity), []).append(d.other)
            far.setdefault(node(d.other), []).append(d.entity)
    for d in ordered:
        if d.kind != "same":
            continue
        a, b = find(node(d.entity)), find(node(d.other))
        if a == b:
            continue
        small, large = (a, b) if len(far.get(a, ())) <= len(far.get(b, ())) else (b, a)
        if any(find(node(y)) == large for y in far.get(small, ())):
            continue
        parent[small] = large
        far.setdefault(large, []).extend(far.pop(small, ()))

    groups: dict[str, list[str]] = {}
    for n in names:
        groups.setdefault(find(node(n)), []).append(n)
    # Each group's newest `same` with both names in it, in one walk of the decisions.
    asked = set(names)
    newest: dict[str, Decision] = {}
    for d in reversed(ordered):
        if d.kind == "same" and d.entity in asked and d.other in asked:
            root = find(node(d.entity))
            if root == find(node(d.other)):
                newest.setdefault(root, d)
    out: dict[str, Cluster] = {}
    for root, group in groups.items():
        cluster = _cluster(facts, group, flat, newest.get(root))
        out.update(dict.fromkeys(group, cluster))
    return out


def _cluster(
    facts: Facts, group: list[str], flat: Mapping[str, str], same: Decision | None
) -> Cluster:
    degree = facts.degree
    inside = set(group)
    hidden = {n: facts.decisions.hidden[n] for n in group if n in facts.decisions.hidden}
    if same is not None:
        display = same.display()
    else:
        # The head of the star with the highest summed degree.
        weight: dict[str, int] = {}
        for n in group:
            head = flat[n] if flat[n] in inside else n
            weight[head] = weight.get(head, 0) + degree.get(n, 0)
        display = min(weight, key=lambda h: (-weight[h], h))
    by_degree = sorted(group, key=lambda n: (-degree.get(n, 0), n))
    if display in hidden:
        display = next((n for n in by_degree if n not in hidden), display)
    names = (display, *(n for n in by_degree if n != display))
    return Cluster(display, names, hidden, same)


def with_decisions(
    facts: Facts, added: Iterable[Decision] = (), removed: str | None = None
) -> Facts:
    """`facts` as a read would gather them with `added` in force and the decision
    `removed` revoked: what a decision's preview compares against."""
    kept = (d for d in facts.decisions.ordered if d.decision_id != removed)
    return replace(facts, decisions=decisions([*kept, *added]))


def not_current_across_names(
    facts: Iterable[tuple[str, str, str, datetime]], by_name: Mapping[str, Cluster]
) -> dict[tuple[str, str, str], tuple[str, str]]:
    """The values a read serves as not current because the identity joins their subject
    to another stored name: in each (cluster, relation) of `facts` (subject, relation,
    object, last seen), the value seen last stays current, and a different value stated
    under another name of the cluster is not. Maps each such (subject, relation, object)
    to the (subject, object) that stays current. A subject `by_name` lacks is joined to
    no other name; the caller keeps only the single-valued relations."""
    groups: dict[tuple[str, str], list[tuple[str, str, str, datetime]]] = {}
    for fact in facts:
        cluster = by_name.get(fact[0])
        if cluster is not None:
            groups.setdefault((cluster.display_name, fact[1]), []).append(fact)
    out: dict[tuple[str, str, str], tuple[str, str]] = {}
    for group in groups.values():
        newest = max(group, key=lambda f: (f[3], f[0]))
        for subject, relation, value, _ in group:
            if subject != newest[0] and value != newest[2]:
                out[(subject, relation, value)] = (newest[0], newest[2])
    return out


def decision_id(
    org: str, namespace: str, kind: str, names: Iterable[str], kept: str, n: int
) -> str:
    """The id of the `n`-th decision of `kind` on `names` that keeps the name `kept`
    (empty but for `same`): a retry, or two admins deciding at once, write one decision,
    and a decision revoked and made again is the next one."""
    parts = (org, namespace, kind, *sorted(names), kept, str(n))
    return str(uuid.uuid5(NAMESPACE_LOOM, "\x1f".join(parts)))


def _version(name: str) -> str:
    """A version without its leading `v` and its trailing `.0` parts: `v1.2.0` is `1.2`."""
    text = name.removeprefix("v")
    while text.endswith(".0"):
        text = text[:-2]
    return text


def identifiers_differ(a: str, b: str) -> bool:
    """Whether two names are two different commits or two different versions, which a
    person can never join: each names one immutable thing. A short hash and the full
    hash it abbreviates are one commit, and `v1.2` and `1.2.0` one version."""
    kind = identifier_kind(a)
    if kind != identifier_kind(b) or kind not in ("commit", "version"):
        return False
    if kind == "commit":
        ha, hb = a.removeprefix("commit:"), b.removeprefix("commit:")
        return not (ha.startswith(hb) or hb.startswith(ha))
    return _version(a) != _version(b)


def _in_one(by_name: Mapping[str, Cluster], a: str, b: str) -> bool:
    ca, cb = by_name.get(a), by_name.get(b)
    return ca is not None and cb is not None and a in cb.names and b in ca.names


def blocking_for_same(
    facts: Facts, by_name: Mapping[str, Cluster], a: str, b: str
) -> list[Decision]:
    """What refuses a person's `same` on `a` and `b`, given the clusters of every name a
    read gathered for them: the `not_entity` in force on either name (a `same` never
    unhides a name), and each `different` in force with one name in each of their two
    clusters, which would end inside the union (a `different` always wins)."""
    hidden = facts.decisions.hidden
    out = [hidden[n] for n in dict.fromkeys((a, b)) if n in hidden]
    ca, cb = by_name.get(a), by_name.get(b)
    if ca is None or cb is None or _in_one(by_name, a, b):
        return out
    in_a, in_b = set(ca.names), set(cb.names)
    out += (
        d
        for d in facts.decisions.ordered
        if d.kind == "different"
        and ((d.entity in in_a and d.other in in_b) or (d.entity in in_b and d.other in in_a))
    )
    return out


def blocking_for_different(
    facts: Facts, by_name: Mapping[str, Cluster], different: Decision
) -> list[Decision]:
    """The `same` decisions in force that a person's `different` would undo: each joins
    its two names now, and with the `different` in force a union would join that pair,
    so the algebra skips it (a `different` always wins). The caller revokes them first,
    so the history reads as a sequence."""
    a, b = different.entity, different.other
    if not _in_one(by_name, a, b):
        return []
    after = clusters(with_decisions(facts, [different]), by_name)
    return [
        d
        for d in facts.decisions.ordered
        if d.kind == "same"
        and _in_one(by_name, d.entity, d.other)
        and not _in_one(after, d.entity, d.other)
    ]


def join_decision(facts: Facts, mention: str, canonical: str) -> Decision | None:
    """The newest person decision in force the algebra applies to the automatic join
    `mention → canonical`: a `different` that cuts `mention` from its star, a `same`
    naming both, or a `not_entity` on either. The join stays in the map while it is in
    force, so a revoke restores it."""
    head = star(facts, mention)

    def applies(d: Decision) -> bool:
        if d.kind == "not_entity":
            return d.entity in (mention, canonical)
        if d.kind == "same":
            return {mention, canonical} <= {d.entity, d.other}
        if mention not in (d.entity, d.other):
            return False
        other = d.other if d.entity == mention else d.entity
        leaving = d.entity if d.entity != head else d.other
        return star(facts, other) == head and leaving == mention

    return next((d for d in reversed(facts.decisions.ordered) if applies(d)), None)


ConfidenceBand = Literal["high", "medium", "low"]


def confidence_band(confidence: float) -> ConfidenceBand:
    """The band a person reads an automatic join's confidence in."""
    if confidence >= 0.97:
        return "high"
    return "medium" if confidence >= 0.9 else "low"


_STRATEGY_LABELS: Final = {
    "variant": "spelling variant",
    "fuzzy": "similar spelling",
    "exact": "same name",
}


def strategy_label(strategy: str) -> str:
    """An automatic join's strategy in words."""
    return _STRATEGY_LABELS.get(strategy, strategy.replace("_", " "))


def hidden_name_line(name: str, namespace: str | None, home: str) -> str:
    """The one line a text surface (the `loom_search` text, a `context.pack`) prints for an
    `identity` entry whose name a person marked not an entity: the read matched nothing
    for it, and the line says why, so a reader does not retry its spellings. The other
    entries print nothing. `namespace` is the entry's, set when the read covered several;
    one other than `home`, the namespace the read addressed, is named."""
    where = "this namespace" if namespace in (None, home) else f"namespace {namespace}"
    return f"('{name}' is marked not an entity in {where})"


# not a setting: the names whose spellings one process keeps worked out
NAMES_KEPT: Final = 16_384
# Separators a text and a name are compared across: `payments-ledger`, `payments_ledger`,
# `payments ledger` and `payments/ledger` read alike.
_ALIKE: Final = re.compile(r"[-_ /]+")


def _alike(text: str) -> str:
    return _ALIKE.sub(" ", fold_case(text))


@lru_cache(maxsize=NAMES_KEPT)
def _named(name: str) -> re.Pattern[str] | None:
    """`name`'s spellings (`entity_spellings`, else the name itself), case-folded and
    separators alike, as one pattern matched at word boundaries; None when none is left."""
    forms = sorted({_alike(s) for s in entity_spellings(name) or [name]} - {""})
    if not forms:
        return None
    return re.compile(rf"(?<!\w)(?:{'|'.join(map(re.escape, forms))})(?!\w)")


def names_in_text(text: str, names: Iterable[str]) -> frozenset[str]:
    """Those of the stored `names` that `text` names: some spelling of one
    (`entity_spellings`), case-folded, separators alike, at word boundaries."""
    folded = _alike(text)
    return frozenset(n for n in names if (named := _named(n)) and named.search(folded))


def is_residue(text: str, entities: Iterable[str], pair: tuple[str, str]) -> bool:
    """Whether a served row is one a `different` on `pair` cannot separate: its
    `entities` hold one name of the pair while its text names the other and not that
    one, so search's entity filter still finds it under the name it was stored with."""
    held = set(entities)
    named = names_in_text(text, pair)
    a, b = pair
    return (a in held and named == {b}) or (b in held and named == {a})
