"""The cross-repository leg of code.callers and code.impact, and the contract edges
between a repository group's members.

Given `repo_group`, the leg finds the callers of the call's targets in the group's other
members through contract facts: the targets' keys (a route they serve, an IDL type or
method they define, a published package they are in) are matched against the other
members' calls, references and imports in one primary-key read, and the line of each
site shown is read from its chunk. The targets are code.callers' seeds and code.impact's
touched rows, after the messages, enums and services of the IDL files code.impact's diff or
files change (`idl_targets`), which its diff shape does not touch. Without `repo_group`, a
call whose targets carry a key, in a namespace a group with another repository holds,
says the group was not searched (`not_searched`).

The leg runs as a task beside the in-repo walk (`Side`), under its own deadline and with
its statements cut when it is, and never fails the op: past the deadline it answers the
`deadline` cause, and a failed read `deployment_unknown`. Every answer is a lower bound:
a gateway, a rewrite, a dynamic URL or a client the index does not extract hides a
caller.

The caches hold facts of a namespace, never authorization: they are read only for
members the caller was authorized on, and a re-ingest shows within their TTL, which the
lower bound already allows.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import islice
from typing import Any

from server.code.api.models_repo_groups import CrossRepoBlock, CrossRepoRow
from server.code.app import groups
from server.code.app.spans import set_code_span_attributes
from server.code.app.symbol.diff import Hunk
from server.code.domain import contracts
from server.code.domain.extract.chunker import continuation_prefixes
from server.code.domain.extract.lang_detect import detect_by_extension
from server.code.domain.index.epistemic import (
    CAUSE_CALLS_NOT_EXTRACTED,
    CAUSE_CONTRACT_MATCH,
    CAUSE_CROSS_REPO_NOT_SEARCHED,
    CAUSE_DEADLINE,
    CAUSE_DEPLOYMENT_UNKNOWN,
    CAUSE_TRUNCATED,
    Envelope,
)
from server.code.domain.index.grep_plan import MIN_LITERAL_BYTES
from server.code.domain.index.remote import repo_key
from server.code.domain.spread import round_robin_by_file
from server.code.domain.symbol_body import retained_source_lines
from server.code.store.index import CodeRepo
from server.code.store.index.contracts import FACET_ROWS_LIMIT
from server.core.ch import shared_work, statement_timeout, stops_when_cut
from server.core.errors import BackendTimeoutError, ValidationError
from server.core.ttl_cache import TtlCache
from server.embedding.embedder import served_model_label
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.settings import settings

logger = logging.getLogger(__name__)

# not a setting: the `group` shape budgets of code.callers and code.impact price the leg
CROSS_REPO_DEADLINE_S = 1.5
# not a setting: the targets one leg keys (a diff's touched rows, a name's seeds)
MAX_TARGETS = 40
# The `cross_repo` block's caps beside `contracts.PER_MEMBER`, which the repository groups
# page states.
MAX_ROWS = 50  # not a setting: sites in all
MAX_LINE_CHARS = 200  # not a setting: the characters of a site's line shown
# not a setting: the members `calls_not_extracted` names
MAX_NOT_EXTRACTED = 5
# not a setting: the groups a `cross_repo_not_searched` cause names
MAX_GROUPS_NAMED = 3
# not a setting: the handler names one registration lookup reads chunks for
MAX_REGISTRATION_NAMES = 3
# The kinds whose handler may be registered as a route away from its definition.
_HANDLER_KINDS = ("function", "method")
# The IDL languages, and the kinds an IDL file defines a type or a service as (a
# message, an enum, a service, a union, a scalar or typedef).
_IDL_LANGS = frozenset({"proto", "thrift", "graphql"})
_IDL_KINDS = ("struct", "enum", "interface", "union", "type")
# A string literal on one line: a route's path is no handler name.
_QUOTED = re.compile(r"""'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*"|`(?:[^`\\\n]|\\.)*`""")
# A character of a Java type argument list one level deep: no run of it crosses a bracket,
# a brace, a parenthesis, `;` or `=`, so a declaration search reads each run once
_TYPE_ARG = r"[^;{}()=<>]"
# The type kinds the one-type check counts: how the Java and Kotlin lanes store a type
_TYPE_KINDS = frozenset({"class", "interface", "enum", "record"})

CALLEES_REFUSAL = (
    "code.callees: repo_group is not supported; cross-repository edges are callers "
    "(code.callers) or impact (code.impact)"
)
_NO_OTHER = "no other indexed repository in the group"
# What the index holds, never what the target serves: a reader that gives a route up writes
# no row, so a handler whose route was skipped looks like one that serves none.
_NO_KEYS = (
    "the index holds no HTTP route, IDL type or method, or published package for the "
    "target; the index does not see a route it skipped, such as one in a file it could "
    "not fully parse"
)
_NO_KEYS_CUT = (
    "the index holds no HTTP route, IDL type or method, or published package for the "
    f"first {MAX_TARGETS} targets, and the rest were not keyed; the index does not see a "
    "route it skipped, such as one in a file it could not fully parse"
)
_PAST_DEADLINE = "the cross-repository leg ran past its deadline"
_FAILED = "the cross-repository leg failed"

# Each keyed (org, namespace): a namespace's routes and published packages change only
# when it ingests, and whether a member holds consumer rows only when it is backfilled.
_EXPORTS: TtlCache[tuple[str, str], tuple[tuple[str, str], ...]] = TtlCache(
    600.0, name="code.pkg_exports", maxsize=1024
)
_ROUTE_SITES: TtlCache[tuple[str, str], tuple[dict[str, Any], ...]] = TtlCache(
    600.0, name="code.route_sites", maxsize=1024
)
_COVERAGE: TtlCache[tuple[str, str], bool] = TtlCache(
    600.0, name="code.contract_coverage", maxsize=1024
)
# How long a member found holding no consumer row is kept so: its backfill clears
# `calls_not_extracted` within it.
_UNCOVERED_TTL_S = 60.0  # not a setting: the guide states it


class Side:
    """The cross-repository leg of one call, run as a task beside the in-repo walk:
    `start` once the targets are known, `merge` once the envelope is final (code.impact
    resets it for some verdicts), `cancel` on every exit. `members` is the group's when
    the call named one; an inactive side (code.callees, or a reader that runs no
    not-searched check) does nothing."""

    __slots__ = ("_task", "active", "members")

    def __init__(self, members: Sequence[str] = (), *, active: bool = True) -> None:
        self.members = list(members)
        self.active = active
        self._task: asyncio.Future[CrossRepoBlock | None] | None = None

    def start(
        self,
        repo: CodeRepo,
        org: str,
        ns: str,
        targets: list[dict[str, Any]],
        *,
        hunks: Mapping[str, Sequence[Hunk]] | None = None,
        files: Sequence[str] = (),
    ) -> None:
        """Start the leg on `targets`, and for code.impact's diff (its parsed `hunks` per
        file) or `files` on the IDL definitions they change too (`idl_targets`). Its
        statements go out with `readonly = 2` and the leg's deadline, so a cut leg stops
        them in ClickHouse too. Without a group, targets or a change there is nothing to
        say, so nothing is read."""
        if not self.active:
            return
        if not (targets or self.members or hunks or files):
            return
        with stops_when_cut(), statement_timeout(CROSS_REPO_DEADLINE_S):
            self._task = asyncio.ensure_future(
                _leg(repo, org, ns, self.members, targets, hunks or {}, files)
            )

    async def merge(self, env: Envelope) -> CrossRepoBlock | None:
        """The leg's block, its causes folded into `env`: `contract_match` when a group's
        targets carry a key, the not-searched causes otherwise. Either makes the answer
        a lower bound."""
        if self._task is None:
            return None
        block = await self._task
        if block is None:
            return None
        if self.members:
            added = [CAUSE_CONTRACT_MATCH] if block.keys else []
        else:
            added = block.causes
        if added:
            env.epistemic, env.causes = "lower_bound", [*env.causes, *added]
        return block

    def cancel(self) -> None:
        if self._task is not None:
            self._task.cancel()


async def side_for(
    repo_group: str, org: str, ns: str, *, op: str, check_unsearched: bool = True
) -> Side:
    """The side of a code.callers, code.callees or code.impact call. Given `repo_group`,
    the group's members once the caller reads every one, `ns` among them: authorization
    runs first, so a caller never learns the members of a group it cannot use. Without
    it, a side that runs the not-searched check, unless `op` is code.callees or
    `check_unsearched` is False (a reader that cannot act on its cause)."""
    group = repo_group.strip()
    if not group:
        return Side(active=check_unsearched and op != "code.callees")
    if op == "code.callees":
        raise ValidationError(CALLEES_REFUSAL)
    members = await groups.authorize(org, group, op=op)
    if ns not in members:
        raise ValidationError(
            f"{op}: namespace {ns!r} is not a member of repository group {group!r}; "
            "pass namespace set to a member"
        )
    note_budget_shape("group")
    set_code_span_attributes(group_members=len(members))
    return Side(members)


async def _leg(
    repo: CodeRepo,
    org: str,
    ns: str,
    members: list[str],
    targets: list[dict[str, Any]],
    hunks: Mapping[str, Sequence[Hunk]],
    files: Sequence[str],
) -> CrossRepoBlock | None:
    started = time.monotonic()
    block: CrossRepoBlock | None
    try:
        block = await asyncio.wait_for(
            _answer(repo, org, ns, members, targets, hunks, files), CROSS_REPO_DEADLINE_S
        )
    except (TimeoutError, BackendTimeoutError):
        block = _unanswered(members, "cross_repo_deadline", _PAST_DEADLINE, CAUSE_DEADLINE)
    except Exception as e:  # the cross-repository leg must not fail the in-repo answer
        # the not-searched check notes nothing in the answer: this is its only trace
        logger.debug("cross-repository leg failed: %s", e, exc_info=True)
        block = _unanswered(members, "cross_repo_failed", _FAILED, error=e)
    set_code_span_attributes(
        cross_repo_keys=block.keys if block else 0,
        cross_repo_rows=len(block.rows) if block else 0,
        cross_repo_ms=round((time.monotonic() - started) * 1000),
    )
    return block


async def _answer(
    repo: CodeRepo,
    org: str,
    ns: str,
    members: list[str],
    targets: list[dict[str, Any]],
    hunks: Mapping[str, Sequence[Hunk]],
    files: Sequence[str],
) -> CrossRepoBlock | None:
    """The group's block, or without a group the not-searched block, on the IDL
    definitions `hunks` and `files` change and then `targets`: first, so the targets'
    cap (`MAX_TARGETS`) cuts a diff's touched rows before the definitions only this leg
    finds. Without a group, nothing is read, and the change is not placed, unless a
    group a grouped call would search holds `ns` (`_searchable`)."""
    searchable = [] if members else await _searchable(org, ns)
    if not (members or searchable):
        return None
    cut = False
    if changed := _changed_idl(hunks, files):
        defined, cut = await idl_targets(repo, org, ns, changed)
        targets = [*defined, *targets]
    if members:
        return await callers_leg(repo, org, ns, members, targets, cut=cut)
    return await not_searched(repo, org, ns, targets, searchable)


@dataclass(frozen=True)
class Changed:
    """What a change does to one file on the old side, the revision the index holds."""

    removed: tuple[tuple[int, int], ...] = ()  # line ranges it deletes or replaces
    after: tuple[int, ...] = ()  # the lines runs of added lines follow
    whole: bool = False  # `files`: the whole file

    def touches(self, start: int, end: int) -> bool:
        """Whether the change is inside lines `start`..`end`: it replaces one of them,
        or adds lines between two of them."""
        return (
            self.whole
            or any(a <= end and b >= start for a, b in self.removed)
            or any(start <= k < end for k in self.after)
        )


def _changed_idl(hunks: Mapping[str, Sequence[Hunk]], files: Sequence[str]) -> dict[str, Changed]:
    """The IDL files a diff's `hunks` and `files` change, each with what changes in it:
    a file the diff holds hunks for by its hunks, and one only `files` names whole
    (code.impact on a pull request sends both, its files and its diff)."""
    out: dict[str, Changed] = {}
    for path, file_hunks in hunks.items():
        if detect_by_extension(path) in _IDL_LANGS:
            out[path] = Changed(
                removed=tuple(r for h in file_hunks for r in h.removed),
                after=tuple(i.after for h in file_hunks for i in h.inserted),
            )
    for path in files:
        if detect_by_extension(path) in _IDL_LANGS:
            out.setdefault(path, Changed(whole=True))
    return out


async def idl_targets(
    repo: CodeRepo, org: str, ns: str, changed: Mapping[str, Changed]
) -> tuple[list[dict[str, Any]], bool]:
    """The messages, enums and services of `changed` IDL files that the change is inside,
    from the first `MAX_TARGETS` files in path order, and whether files past them were
    left out. code.impact's diff shape touches functions and classes, which an IDL type
    is not, so a change to a message reaches the leg here. One read of the files' rows."""
    paths = sorted(changed)
    rows = await repo.functions_for_paths(org, ns, paths[:MAX_TARGETS], kinds=_IDL_KINDS)
    placed = [
        r
        for r in rows
        if (c := changed.get(str(r["path"]))) is not None
        and c.touches(int(r.get("start_line") or 0), int(r.get("end_line") or 0))
    ]
    return placed, len(paths) > MAX_TARGETS


def _unanswered(
    members: Sequence[str], effect: str, note: str, *causes: str, error: object = ""
) -> CrossRepoBlock | None:
    """The block of a grouped leg that did not answer, the request noting `effect`; None
    for the not-searched check, which the caller did not ask for."""
    if not members:
        return None
    degradations.partial("code_index", effect, error)
    return CrossRepoBlock(
        rows=[],
        per_member={},
        truncated=False,
        causes=[*causes, CAUSE_DEPLOYMENT_UNKNOWN],
        note=note,
    )


async def _searchable(org: str, ns: str) -> list[str]:
    """The groups a call with `repo_group` would search from `ns`, in name order: those
    holding it with another indexed repository than its own (`_others`), from one pass
    over the configured entries. A miss fills the org's group cache, every later call's
    answer, so the read runs as shared work, not as this call's cut read."""
    with shared_work():
        held = [g for g in await groups.org_groups(org) if ns in g.members]
    if not held:
        return []
    entries = _repositories(org, {m for g in held for m in g.members})
    return [g.repo_group for g in held if _others(ns, g.members, entries)]


async def _cached[K, V](cache: TtlCache[K, V], key: K, read: Callable[[], Awaitable[V]]) -> V:
    """`cache`'s value under `key`, read once on a miss. The fill is every later call's
    answer, so it runs as shared work, not as this call's cut read."""
    hit = cache.get(key)
    if hit is None:
        with shared_work():
            hit = await read()
        cache.put(key, hit)
    return hit


async def target_keys(
    repo: CodeRepo,
    org: str,
    ns: str,
    targets: list[dict[str, Any]],
    *,
    registration: bool,
) -> tuple[dict[str, contracts.Match], bool]:
    """The consumer keys, each with its match, of at most `MAX_TARGETS` targets
    (definition rows) in `ns`: the routes served inside their spans, the IDL names
    defined at their first lines and the keys of the published packages they are in
    (`contracts.target_keys_at`); and whether a cap left some out, a target past
    `MAX_TARGETS` or a key past the key cap (`contracts.capped_keys`, IDL names first).
    With `registration`, a handler whose route is registered elsewhere (an Express
    `router.get(path, handler)`, a Django `path(...)`, a Laravel `Route::get(path,
    [Controller::class, 'method'])`) also takes that route's keys when no route is served
    inside a span."""
    cut = len(targets) > MAX_TARGETS
    targets = targets[:MAX_TARGETS]
    paths = sorted({str(t.get("path") or "") for t in targets} - {""})
    if not paths:
        return {}, cut
    facets, exports = await asyncio.gather(
        repo.target_facets(org, ns, paths),
        _cached(_EXPORTS, (org, ns), lambda: _exports(repo, org, ns)),
    )
    routes, idl, packages = contracts.target_keys_at(targets, facets, exports)
    if registration and not routes and any(t.get("kind") in _HANDLER_KINDS for t in targets):
        routes = await _registered_routes(repo, org, ns, targets)
    keys, capped = contracts.capped_keys(routes, idl, packages)
    return keys, cut or capped


async def _exports(repo: CodeRepo, org: str, ns: str) -> tuple[tuple[str, str], ...]:
    return tuple(await repo.package_exports(org, ns))


async def _route_sites(repo: CodeRepo, org: str, ns: str) -> tuple[dict[str, Any], ...]:
    return tuple(await repo.route_sites(org, ns))


def _inside(path: str, line: int, targets: Sequence[dict[str, Any]]) -> bool:
    return any(
        str(t.get("path") or "") == path
        and int(t.get("start_line") or 0) <= line <= int(t.get("end_line") or 0)
        for t in targets
    )


def _by_file(
    chunks: Sequence[dict[str, Any]], *key: str
) -> dict[tuple[str, ...], list[dict[str, Any]]]:
    """`chunks` grouped by file, the file named by the values of the `key` columns, each
    file's chunks in read order."""
    out: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    for c in chunks:
        out.setdefault(tuple(str(c[k]) for k in key), []).append(c)
    return out


def _lines_to(chunks: Sequence[dict[str, Any]], line: int) -> tuple[list[str], bool]:
    """The lines of the smallest of one file's `chunks` covering `line` (read smallest
    first), from its first line through `line`, and whether that chunk opens its unit: a
    later piece of a unit split for its size opens with a continuation header, and its
    first line is inside the unit. ([], False) when none maps it."""
    for c in chunks:
        start, end = int(c["start_line"]), int(c["end_line"])
        if start <= line <= end and (lines := retained_source_lines(c)) is not None:
            opens = not str(c["content"]).startswith(continuation_prefixes())
            return lines[: line - start + 1], opens
    return [], False


def _line_at(chunks: Sequence[dict[str, Any]], line: int) -> str:
    """The text of `line` in the smallest of one file's `chunks` covering it, stripped; ''
    when none maps it."""
    lines, _ = _lines_to(chunks, line)
    return lines[-1].strip() if lines else ""


def _passes(name: str, classes: Iterable[str]) -> Callable[[str], bool]:
    """Whether a registration line passes the handler `name`, a function ('' in `classes`)
    or a method of one of `classes`: as a word outside the line's string literals and not
    called, so neither the route's path nor its registration call (`router.get(`) is a
    handler named `orders` or `get`; or, for a method, as a Laravel action, which names it
    only inside quotes after its class, under any namespace: `'OrderController@show'` or
    `[OrderController::class, 'show']`. A quoted name without its class
    (`Route::view('/x', 'show')`) or after another class passes nothing."""
    word = re.compile(rf"(?<![\w$]){re.escape(name)}(?![\w$]|\s*\()")

    def unquoted(line: str) -> bool:
        return word.search(_QUOTED.sub("", line)) is not None

    owners = "|".join(re.escape(c) for c in sorted(classes) if c)
    if not owners:
        return unquoted
    cls = rf"(?:[\w\\]*\\)?(?:{owners})"
    method = re.escape(name)
    action = re.compile(
        rf"""(['"]){cls}@{method}\1|\[\s*{cls}::class\s*,\s*(['"]){method}\2\s*\]"""
    )
    return lambda line: action.search(line) is not None or unquoted(line)


def _java_passes(name: str, owners: Collection[str]) -> Callable[[str, Sequence[str], bool], bool]:
    """Whether a Java registration passes the method `name` of a type in `owners` (the
    innermost type of each `.java` target of that name whose owner names one type in the
    namespace). Called with the site's verb (the first word of its facet name), the lines
    of its chunk from the chunk's first line through the site's line, and whether that
    chunk opens its method. The site's line, string literals removed, must hold exactly
    one method reference and one call of the verb, since another call of it may be a
    registration the walk gave up; the reference must follow that call, as an argument of
    it or of the call whose argument holds it; and it must name `name` with a qualifier
    that is an owner (`UserHandler::list`) or a parameter of the registering method
    declared with an owner's type (`UserHandler h` … `h::list`), which the chunk names
    after a type-like word nowhere else before the reference. The parameters are the text
    before the first `{` of a chunk that opens its method. A declaration in the method's
    body is not read: a loop or `catch` variable, a lambda parameter or a block's local
    may be out of scope at the reference, where a field of another type has its name. A
    bare word, a call, `this`, a reference through a field or a local, a variable named
    twice, a variable in a later piece of a method split for its size, and every other
    line pass nothing."""
    if not owners:  # an empty alternation would match a declaration of any type
        return lambda _verb, _lines, _opens: False
    reference = re.compile(rf"(?<![\w$.])([A-Za-z_$][\w$]*)\s*::\s*{re.escape(name)}(?![\w$])")
    types = "|".join(re.escape(o) for o in sorted(owners))

    def passes(verb: str, lines: Sequence[str], opens: bool) -> bool:
        line = _QUOTED.sub("", lines[-1]) if lines else ""
        calls = list(islice(re.finditer(rf"(?<![\w$]){re.escape(verb)}\s*\(", line), 2))
        ref = reference.search(line) if line.count("::") == 1 else None
        if (
            len(calls) != 1
            or ref is None
            or ref.start() < calls[0].end()
            or not _an_argument(line[calls[0].end() : ref.start()])
        ):
            return False
        var = ref[1]
        if var in owners:
            return True
        before = _QUOTED.sub("", "".join(lines[:-1])) + line[: ref.start()]
        params, brace, _ = before.partition("{")
        # `this` spells no type, even as a receiver parameter; a later piece of a split
        # method, or text with no `{`, shows no parameter list
        if var == "this" or not opens or not brace:
            return False
        declared = re.compile(
            rf"(?<![\w$.])(?:{types})(?:\s*<{_TYPE_ARG}*(?:<{_TYPE_ARG}*>{_TYPE_ARG}*)*>)?"
            rf"\s+{re.escape(var)}(?![\w$])"
        )
        named = re.compile(rf"[\w$>\]]\s+{re.escape(var)}(?![\w$])").finditer(before)
        return declared.search(params) is not None and len(list(islice(named, 2))) == 1

    return passes


def _an_argument(between: str) -> bool:
    """Whether a reference is an argument of a verb call or of the call whose argument
    holds it, given the text from inside the verb call's `(` to the reference: still at
    depth 1 inside the verb call, or back at depth 0 once it closed, never below."""
    depth, closed = 1, False
    for ch in between:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return False
            closed = closed or depth == 0
    return depth == (0 if closed else 1)


def _linkable_sites(
    sites: Sequence[dict[str, Any]], targets: Sequence[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The route sites outside every target's span that a registration line can name, the
    `.java` ones and the others. A `.java` site counts only as the one route site of its
    line, over the whole list: `_java_passes` reads a line, not a call. When the list is
    full, the sites of its last line may have been cut, so a `.java` site there does not."""
    lines = Counter(_at(s) for s in sites)
    last = _at(sites[-1]) if len(sites) >= FACET_ROWS_LIMIT else None
    java: list[dict[str, Any]] = []
    other: list[dict[str, Any]] = []
    for s in sites:
        at = _at(s)
        if _inside(*at, targets):
            continue
        if not at[0].endswith(".java"):
            other.append(s)
        elif lines[at] == 1 and at != last:
            java.append(s)
    return java, other


async def _owner_types(
    repo: CodeRepo, org: str, ns: str, targets: Sequence[dict[str, Any]]
) -> set[str]:
    """The owner types (qualified names) of the `.java` targets whose owner's simple name
    names exactly one type in the namespace, over both tiers and every language: one
    `name_candidates` read. A registration line spells a simple name, which two types of
    that name would make the handler of both."""
    owners = sorted({contracts.symbol_and_owner(t)[1] for t in targets} - {""})
    found = await repo.name_candidates(org, ns, owners) if owners else {}
    out: set[str] = set()
    for owner in owners:
        types = {qn for _, qn, kind in found.get(owner, ()) if kind in _TYPE_KINDS}
        if len(types) == 1:
            out |= types
    return out


async def _registered_routes(
    repo: CodeRepo, org: str, ns: str, targets: list[dict[str, Any]]
) -> list[str]:
    """The keys of the routes whose registration line passes a handler target: the
    namespace's route sites outside every target's span, and per name (at most
    `MAX_REGISTRATION_NAMES`, each long enough for the n-gram index to narrow) one chunk
    read of the sites' lines that hold it. A `.java` target is checked only against `.java`
    sites, by a method reference of its type (`_java_passes`), and only when its type's
    simple name names one type in the namespace; any other target only against the other
    sites, as a word (`_passes`). `route_sites` reads no Java annotation route: it keys
    its handler through the handler's span, and its line holds no method reference."""
    handlers: dict[str, list[dict[str, Any]]] = {}
    for t in targets:
        if t.get("kind") in _HANDLER_KINDS:
            handlers.setdefault(contracts.symbol_and_owner(t)[0], []).append(t)
    names = [n for n in handlers if len(n.encode()) >= MIN_LITERAL_BYTES][:MAX_REGISTRATION_NAMES]
    if not names:
        return []
    every = await _cached(_ROUTE_SITES, (org, ns), lambda: _route_sites(repo, org, ns))
    java_sites, other_sites = _linkable_sites(every, targets)
    held = [t for n in names for t in handlers[n]]
    java = [t for t in held if _is_java(t)]
    types = await _owner_types(repo, org, ns, java) if java and java_sites else set()
    classes: dict[str, set[str]] = {}  # each name's owners among the other targets
    java_owners: dict[str, set[str]] = {}  # each name's owners among the kept `.java` ones
    for t in held:
        name, owner = contracts.symbol_and_owner(t)
        if not _is_java(t):
            classes.setdefault(name, set()).add(owner)
        elif str(t.get("qualified_name") or "").rsplit(".", 1)[0] in types:
            java_owners.setdefault(name, set()).add(owner)
    reads = [
        (n, [*(java_sites if n in java_owners else ()), *(other_sites if n in classes else ())])
        for n in names
    ]
    reads = [(n, sites) for n, sites in reads if sites]
    model = served_model_label(settings.embedding_model)
    chunks = await asyncio.gather(
        *(repo.lines_naming(org, ns, model, [_at(s) for s in sites], n) for n, sites in reads)
    )
    keys: list[str] = []
    for (name, sites), rows in zip(reads, chunks, strict=True):
        files = _by_file(rows, "path")
        java_passes = _java_passes(name, java_owners.get(name, set()))
        passes = _passes(name, classes.get(name, set()))
        for s in sites:
            path, line = _at(s)
            held_chunks = files.get((path,))
            if held_chunks and (
                java_passes(str(s["name"]).split(" ", 1)[0], *_lines_to(held_chunks, line))
                if path.endswith(".java")
                else passes(_line_at(held_chunks, line))
            ):
                keys += contracts.route_query_keys(str(s["name"]))
    return keys


def _is_java(row: Mapping[str, Any]) -> bool:
    return str(row.get("path") or "").endswith(".java")


def _at(site: Mapping[str, Any]) -> tuple[str, int]:
    return str(site["path"]), int(site["line"])


def _repositories(org: str, members: Iterable[str]) -> dict[str, tuple[str, str]]:
    """Each configured member's (repository, `repo_key`), from one pass over the entries."""
    from server.code.domain.index.repos import configured_repos, derived_once

    wanted = set(members)
    with derived_once():
        return {
            c.namespace: (c.repo, repo_key(c.repo, c.git_remote))
            for c in configured_repos()
            if c.org == org and c.namespace in wanted
        }


def _others(
    ns: str, members: Sequence[str], entries: Mapping[str, tuple[str, str]]
) -> dict[str, str]:
    """The members other than `ns` that index another repository than `ns`'s, in group
    order, each with its repository; `entries` are `_repositories`' of the members."""
    own = entries.get(ns, ("", ""))[1]
    return {m: entries[m][0] for m in members if m != ns and m in entries and entries[m][1] != own}


async def _covered(repo: CodeRepo, org: str, members: Sequence[str]) -> set[str]:
    """The members holding any call, reference or import row, each answer cached: a
    member found holding none for `_UNCOVERED_TTL_S` only."""
    have = {m: _COVERAGE.get((org, m)) for m in members}
    unknown = [m for m, v in have.items() if v is None]
    if unknown:
        with shared_work():
            present = await repo.consumer_kinds_present(org, unknown)
        for m in unknown:
            have[m] = holds = m in present
            _COVERAGE.put((org, m), holds, ttl_s=None if holds else _UNCOVERED_TTL_S)
    return {m for m, v in have.items() if v}


def _pick(
    rows: Sequence[dict[str, Any]], others: Sequence[str]
) -> tuple[list[dict[str, Any]], bool]:
    """At most `contracts.PER_MEMBER` sites per member, then `MAX_ROWS` in all, taken one
    member at a time so no member takes every place; truncated when a member had more
    sites or the total cut some."""
    by_member: dict[str, list[dict[str, Any]]] = {m: [] for m in others}
    for r in rows:
        by_member.setdefault(str(r["namespace"]), []).append(r)
    truncated = any(len(v) > contracts.PER_MEMBER for v in by_member.values())
    spread = round_robin_by_file(
        [r for m in others for r in by_member[m][: contracts.PER_MEMBER]],
        lambda r: str(r["namespace"]),
    )
    return spread[:MAX_ROWS], truncated or len(spread) > MAX_ROWS


async def callers_leg(
    repo: CodeRepo,
    org: str,
    ns: str,
    members: list[str],
    targets: list[dict[str, Any]],
    *,
    cut: bool = False,
) -> CrossRepoBlock:
    """The sites in the group's other members that call `targets` (in `ns`) through a
    contract, with each site's line, the rows shown per member and the causes of a lookup
    that ran: `deployment_unknown`, `contract_match` with rows, `truncated` when a cap cut
    something, and `calls_not_extracted:<member>` for a member holding no consumer row.
    The caps are the rows' (`_pick`), the targets' and the keys' (`target_keys`), and the
    changed IDL files' (`idl_targets`, which the caller passes as `cut`). With no other
    repository there is no lookup and no cause; with no key, no lookup, and `truncated`
    only when a cap cut the targets."""
    others = _others(ns, members, _repositories(org, members))
    if not others:
        return CrossRepoBlock(rows=[], per_member={}, truncated=False, causes=[], note=_NO_OTHER)
    keys, capped = await target_keys(repo, org, ns, targets, registration=True)
    cut = cut or capped
    if not keys:
        return CrossRepoBlock(
            rows=[],
            per_member={},
            truncated=cut,
            causes=[CAUSE_TRUNCATED] if cut else [],
            note=_NO_KEYS_CUT if cut else _NO_KEYS,
        )
    matched, covered = await asyncio.gather(
        repo.match_contract_keys(org, list(others), sorted(keys)),
        _covered(repo, org, list(others)),
    )
    # a member with a matched row holds consumer rows whatever the cache read before
    hit = {str(r["namespace"]) for r in matched}
    for m in hit - covered:
        _COVERAGE.put((org, m), True)
    covered |= hit
    picked, truncated = _pick(matched, list(others))
    truncated = truncated or cut
    model = served_model_label(settings.embedding_model)
    sites = [(str(r["namespace"]), str(r["path"]), int(r["line"])) for r in picked]
    files = _by_file(await repo.site_lines(org, model, sites) if sites else [], "namespace", "path")
    rows = [
        CrossRepoRow(
            namespace=m,
            repo=others[m],
            site=f"{path}:{line}",
            line_text=_line_at(files.get((m, path), []), line)[:MAX_LINE_CHARS],
            match=keys[str(r["name"])],
            key=str(r["name"]),
            hint=(
                f"code.read namespace={m} path={path} "
                f"start_line={max(1, line - 5)} end_line={line + 20}"
            ),
        )
        for r, (m, path, line) in zip(picked, sites, strict=True)
    ]
    per_member = {m: 0 for m in others}
    for row in rows:
        per_member[row.namespace] += 1
    missing = [m for m in others if m not in covered][:MAX_NOT_EXTRACTED]
    causes = [
        *([CAUSE_CONTRACT_MATCH] if rows else []),
        CAUSE_DEPLOYMENT_UNKNOWN,
        *([CAUSE_TRUNCATED] if truncated else []),
        *(f"{CAUSE_CALLS_NOT_EXTRACTED}:{m}" for m in missing),
    ]
    return CrossRepoBlock(
        rows=rows,
        per_member=per_member,
        truncated=truncated,
        causes=causes,
        keys=len(keys),
        note=_matched_note(rows, len(keys), len(others), missing),
    )


def _matched_note(rows: Sequence[CrossRepoRow], keys: int, others: int, missing: list[str]) -> str:
    """The block in words: what matched, why it is a lower bound, and the next step."""
    where = f"the group's {others} other {'repository' if others == 1 else 'repositories'}"
    if rows:
        hit = len({r.namespace for r in rows})
        one = len(rows) == 1
        head = (
            f"{len(rows)} {'site' if one else 'sites'} in {hit} of {where} "
            f"{'matches' if one else 'match'} the target's contracts; read one with its hint"
        )
    else:
        head = (
            f"no site in {where} matches the target's {keys} "
            f"{'contract key' if keys == 1 else 'contract keys'}"
        )
    head += "; a lower bound: gateways, rewrites and dynamic URLs are not seen"
    if missing:
        # the languages are those of `contracts.CONTRACT_LANGS`
        head += (
            f"; {', '.join(missing)} {'holds' if len(missing) == 1 else 'hold'} no extracted "
            "call, reference or import: run `loom code backfill --contract-facets` on a "
            "repository indexed before contract facts were extracted; one with no "
            "TypeScript, JavaScript, Python, Go, protobuf, Thrift or GraphQL code, or that "
            "calls no route, IDL type or package, stays named"
        )
    return head


async def not_searched(
    repo: CodeRepo, org: str, ns: str, targets: list[dict[str, Any]], searchable: Sequence[str]
) -> CrossRepoBlock | None:
    """For a call without `repo_group`: a block with no rows and the
    `cross_repo_not_searched:<group>` cause of each group a grouped call would search
    (`searchable`, at most `MAX_GROUPS_NAMED` named), when the targets carry a contract
    key; None otherwise. No registration lookup, so no chunk is read: one facet read
    beside the cached exports. The caller reads `ns` and a group holding it, so naming
    the group leaks nothing."""
    keys, _cut = await target_keys(repo, org, ns, targets, registration=False)
    if not keys:
        return None
    named = searchable[:MAX_GROUPS_NAMED]
    if len(named) == 1:
        note = (
            f"callers in repository group {named[0]!r} were not searched; "
            f"call again with repo_group={named[0]}"
        )
    else:
        note = (
            f"callers in repository groups {', '.join(repr(g) for g in named)} were not "
            "searched; call again with repo_group set to one of them"
        )
    return CrossRepoBlock(
        rows=[],
        per_member={},
        truncated=False,
        causes=[f"{CAUSE_CROSS_REPO_NOT_SEARCHED}:{g}" for g in named],
        keys=len(keys),
        note=note,
    )


async def contract_edges(
    org: str, members: list[str], *, limit: int = 400
) -> list[contracts.ContractEdge]:
    """The contract edges between `members`, which the caller has authorized: per
    (consumer, provider, contract), the consumer's sites, most first, at most `limit`.
    Pairs within one member or one repository are dropped. The reads are cut with the
    caller's request. The provider fold, the longest step at the reads' bounds, runs in a
    thread."""
    repo = CodeRepo()
    with stops_when_cut():
        provider = await repo.provider_facets(org, members)
        owners, packages, capped = await asyncio.to_thread(contracts.edge_owners, provider)
        asked, cut = contracts.edge_packages(packages)
        consumer = await repo.consumer_counts(org, members, sorted(owners), asked)
    if capped or cut:
        degradations.partial("code_index", "contract_edges_capped")
    keys = {m: key for m, (_repo, key) in _repositories(org, members).items()}
    return contracts.fold_edges(consumer, owners, packages, keys, limit=limit)
