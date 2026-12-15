"""What a viewer sees of a run: the tier a viewer has on it, and the projection of an
active run, a linked run and an overlap to that tier.

Pure. The app decides the inputs (whether the viewer reads the run's namespace, the
deployment's `run_presence_scope`, the run's own presence choice, and the viewer's
audience on the run's repository) and these functions decide what each tier shows. A
presence or hidden object is built only here, from the allow-lists below, so no free
text (a goal, `doing`, a summary, a command) reaches a viewer outside the run's
namespace (docs/architecture/run-coordination.md#who-sees-a-run).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from server.tasks.domain.intents import OverlapPair, rank

# The viewer's audience on a repository: `maintainer` (admin on its trunk code
# namespace), `reader` (reads it), else `none`.
Audience = Literal["maintainer", "reader", "none"]
# Who sees presence: a repository's maintainers, every reader of its code index, or
# nobody outside the run's namespace (`settings.run_presence_scope`, which spells the
# same values: settings import no plane).
PresenceScope = Literal["maintainers", "readers", "off"]
# Who sees a run, as its own person reads it (`visible_to`).
VisibleKind = Literal["you", "namespace_readers", "repo_maintainers", "repo_readers"]


class Tier(StrEnum):
    # The viewer reads the run's namespace: the whole run.
    FULL = "full"
    # The presence fields only (ACTIVE_PRESENCE_KEYS, LINKED_PRESENCE_KEYS).
    PRESENCE = "presence"
    # Overlaps only, each naming the viewer's own path or symbol and nothing of the run.
    HIDDEN = "hidden"
    # Nothing, and not counted.
    NONE = "none"


# Every key a presence projection of an active run (`run.active`) keeps.
ACTIVE_PRESENCE_KEYS = frozenset(
    {
        "run_id",
        "namespace",
        "agent",
        "client",
        "actor",
        "branch",
        "repo",
        "repo_id",
        "state",
        "reason",
        "state_since",
        "last_activity_at",
        "started_at",
        "intents",
        "checks",
        "presence_only",
        "open_questions",
        "pr_numbers",
    }
)
# Every key a presence projection of a run linked to a pull request keeps.
LINKED_PRESENCE_KEYS = frozenset(
    {
        "run_id",
        "namespace",
        "client",
        "started_by",
        "started_at",
        "outcome",
        "presence_only",
        "link_source",
        "checks",
        "requirements",
        "pr_number",
    }
)
# Every key of a hidden overlap: the viewer's own path or symbol, never the other run.
HIDDEN_OVERLAP_KEYS = frozenset({"kind", "direction", "path", "symbol", "hidden", "presence_only"})
# Every key of an overlap with a run shown as presence: no declared summary.
PRESENCE_OVERLAP_KEYS = HIDDEN_OVERLAP_KEYS | {
    "run_id",
    "namespace",
    "agent",
    "client",
    "actor",
    "branch",
    "last_activity_at",
    "their_paths",
    "own",
}
# What a presence projection keeps of each check summary and each requirement.
PRESENCE_CHECK_KEYS = frozenset({"name", "latest", "streak"})
PRESENCE_REQUIREMENT_KEYS = frozenset({"id", "covered"})
# What a presence projection keeps of an active run's intents.
PRESENCE_INTENT_KEYS = frozenset({"paths", "sample", "overlaps"})
# The keys of an active run only its own person reads.
_OWN_ONLY = frozenset({"cwd", "visible_to"})
# The one other run that every run at tier HIDDEN is ranked and cut as, each overlap of
# it seen at one time: the order of the hidden overlaps and which of them a cut keeps then
# follow the viewer's own keys alone, never how many runs make them or when each was seen.
HIDDEN_RUN: tuple[str, str] = ("", "")
_HIDDEN_SEEN = datetime(1970, 1, 1)


def tier_of(
    *, readable: bool, restricted: bool, scope: PresenceScope, presence: str, audience: Audience
) -> Tier:
    """The viewer's tier on a run: FULL for a reader of its namespace; otherwise nothing
    for a run of a `restricted` namespace, which answers as a name that does not exist,
    under scope `off`, for a run whose person chose no presence (anything but `on`), or
    for a viewer with no audience on its repository; PRESENCE for a maintainer, or for a
    reader under `readers`; HIDDEN for a reader under `maintainers`."""
    if readable:
        return Tier.FULL
    if restricted or scope == "off" or presence != "on" or audience == "none":
        return Tier.NONE
    if audience == "maintainer" or scope == "readers":
        return Tier.PRESENCE
    return Tier.HIDDEN


def project_active(row: Mapping[str, Any], tier: Tier, *, own: bool) -> dict[str, Any] | None:
    """An active run as `tier` shows it: FULL the whole row, its working directory and
    who sees it only when it is the viewer's `own`; PRESENCE the presence keys, each check
    reduced to its name, latest result and streak, and `presence_only` true; None for
    HIDDEN and NONE, which list no run. The overlaps under `intents` were projected to
    their own runs' tiers when built."""
    if tier is Tier.FULL:
        return dict(row) if own else {k: v for k, v in row.items() if k not in _OWN_ONLY}
    if tier is not Tier.PRESENCE:
        return None
    out = {k: row[k] for k in ACTIVE_PRESENCE_KEYS & row.keys()}
    if "checks" in out:
        out["checks"] = [_only(c, PRESENCE_CHECK_KEYS) for c in out["checks"]]
    if out.get("intents") is not None:
        out["intents"] = _only(out["intents"], PRESENCE_INTENT_KEYS)
    out["presence_only"] = True
    return out


def project_linked(row: Mapping[str, Any], tier: Tier) -> dict[str, Any] | None:
    """A run linked to a pull request as `tier` shows it: FULL the whole row; PRESENCE the
    linked presence keys, each check reduced as `project_active` reduces it, each
    requirement to its id and whether it is covered, and `presence_only` true; None
    otherwise."""
    if tier is Tier.FULL:
        return dict(row)
    if tier is not Tier.PRESENCE:
        return None
    out = {k: row[k] for k in LINKED_PRESENCE_KEYS & row.keys()}
    if "checks" in out:
        out["checks"] = [_only(c, PRESENCE_CHECK_KEYS) for c in out["checks"]]
    if "requirements" in out:
        out["requirements"] = [_only(r, PRESENCE_REQUIREMENT_KEYS) for r in out["requirements"]]
    out["presence_only"] = True
    return out


def project_overlap(
    pair: OverlapPair, tier: Tier, other: Mapping[str, Any]
) -> dict[str, Any] | None:
    """The overlap `pair` with the run `other` names (`run_id`, `namespace`, `agent`,
    `client`, `actor`, `branch`, `last_activity_at`, `their_paths`, `summary`, `own`) as
    `tier` shows that run: FULL everything; PRESENCE everything but the summary, with
    `presence_only`; HIDDEN only the viewer's own side (`hidden_overlap`); None for NONE."""
    if tier is Tier.HIDDEN:
        return hidden_overlap(pair)
    if tier not in (Tier.FULL, Tier.PRESENCE):
        return None
    out: dict[str, Any] = {
        "kind": pair.kind,
        "direction": pair.direction,
        "path": pair.path,
        "symbol": pair.symbol,
        "hidden": False,
        "presence_only": tier is Tier.PRESENCE,
    }
    if tier is Tier.FULL:
        return {**other, **out}
    return {**{k: other[k] for k in (PRESENCE_OVERLAP_KEYS - out.keys()) & other.keys()}, **out}


def hidden_overlap(pair: OverlapPair) -> dict[str, Any]:
    """An overlap naming only what the viewer's own side holds: on `same_path` its file;
    on `same_symbol` the symbol; on `radius`/`calls` its file and the symbol that file
    calls; on `radius`/`called_by` its own symbol, never the other run's file. Nothing
    names the other run."""
    named_path = pair.kind == "same_path" or pair.direction == "calls"
    return {
        "kind": pair.kind,
        "direction": pair.direction,
        "path": pair.path if named_path else "",
        "symbol": "" if pair.kind == "same_path" else pair.symbol,
        "hidden": True,
        "presence_only": False,
    }


def rank_seen(
    pairs: Iterable[OverlapPair], tiers: Mapping[tuple[str, str], Tier]
) -> list[OverlapPair]:
    """The overlaps of `pairs` the viewer sees, ranked (`rank`): a run at tier NONE is
    left out, and the pairs of every HIDDEN run become one pair of `HIDDEN_RUN` per
    overlap it shows (`hidden_overlap`), holding only what that overlap names. A hidden
    overlap is answered once however many runs make it: a second copy would count the
    runs behind it."""
    named: list[OverlapPair] = []
    hidden: set[OverlapPair] = set()
    for pair in pairs:
        tier = tiers.get(pair.other, Tier.NONE)
        if tier is Tier.HIDDEN:
            shown = hidden_overlap(pair)
            hidden.add(
                replace(
                    pair,
                    other=HIDDEN_RUN,
                    path=shown["path"],
                    symbol=shown["symbol"],
                    their_path="",
                    seen=_HIDDEN_SEEN,
                )
            )
        elif tier is not Tier.NONE:
            named.append(pair)
    return rank([*named, *hidden])


def project_overlaps(
    ranked: Iterable[OverlapPair],
    tiers: Mapping[tuple[str, str], Tier],
    others: Mapping[tuple[str, str], Mapping[str, Any]],
    limit: int,
) -> list[dict[str, Any]]:
    """The first `limit` overlaps of `ranked` (`rank_seen`), each projected to its other
    run's tier, those of `HIDDEN_RUN` as hidden overlaps."""
    out: list[dict[str, Any]] = []
    for pair in ranked:
        if len(out) >= limit:
            break
        tier = Tier.HIDDEN if pair.other == HIDDEN_RUN else tiers.get(pair.other, Tier.NONE)
        shown = project_overlap(pair, tier, others.get(pair.other, {}))
        if shown is not None:
            out.append(shown)
    return out


def visible_to(
    namespace: str, presence: str, scope: PresenceScope, repo: str, *, restricted: bool
) -> list[dict[str, str]]:
    """Who sees a run, as its own person reads it: the person, the readers of its
    namespace, and, while the run chose presence, the scope is not `off` and its
    namespace is not `restricted` (as `tier_of` decides), the maintainers
    (`maintainers`) or readers (`readers`) of its repository `repo` (its owner/name or
    id; "" for a run that names no repository)."""
    out: list[dict[str, str]] = [
        {"kind": "you", "name": ""},
        {"kind": "namespace_readers", "name": namespace},
    ]
    if presence == "on" and scope != "off" and repo and not restricted:
        kind: VisibleKind = "repo_maintainers" if scope == "maintainers" else "repo_readers"
        out.append({"kind": kind, "name": repo})
    return out


def _only(item: Mapping[str, Any], keys: frozenset[str]) -> dict[str, Any]:
    return {k: item[k] for k in keys & item.keys()}
