"""The leader-only Postgres writes carry the workers election's term (`LEADER_WRITES` and
`UNFENCED_LEADER_WRITES` in server/workers/registry.py, `server.core.election_fence`).

Whether a statement is sent only by leader-run code is a property of its callers, which no
statement's text shows, so the census holds what text and imports do show:

1. every `fence_args()` call is an argument of a pooled `pg.execute`, `pg.fetch`,
   `pg.fetchrow` or `pg.fetchval` call;
2. every `fence_args()` and `election_fence.transaction()` call under server/ sits in a
   listed function, or in a function of the same module that only listed functions reach
   (by name, and a method by its attribute name), and no other module references it, an
   unlisted function on the way, or a method's class;
3. every listed function reaches one, or another listed function, but one that takes a
   `conn` and writes only on it;
4. a listed function, with the helpers it reaches, opens no `pg.transaction(` or
   `pg.dedicated(`, and every call that passes a listed function a `conn` passes the one
   an enclosing `async with election_fence.transaction() as conn` binds;
5. every reference to a listed function under server/, scripts/, bench/ and dev/ is in its
   own module or a module LEADER_WRITES names for it;
6. every NOT_PICKS entry (a SKIP LOCKED holder) is a listed function, a statement one
   sends, or a key of UNFENCED_LEADER_WRITES.

A new leader-only write outside NOT_PICKS is not seen by its text: the rule in the registry
and the two maps are what a reviewer checks it against."""

from __future__ import annotations

import ast
import importlib
import pathlib
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from functools import cache

from server.workers import registry

REPO = pathlib.Path(__file__).resolve().parents[2]
SCANNED = ("server", "scripts", "bench", "dev")
FENCE = "server.core.election_fence"
PG = "server.core.pg"
POOLED = frozenset({"execute", "fetch", "fetchrow", "fetchval"})
OPENS = frozenset({"transaction", "dedicated"})

Def = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass
class Module:
    """One parsed module: its functions by qualified name (`f`, `Class.f`), what each
    references, and how its local names resolve to modules and their attributes."""

    name: str
    tree: ast.Module
    functions: dict[str, Def] = field(default_factory=dict)
    refs: dict[str, set[str]] = field(default_factory=dict)
    top_refs: set[str] = field(default_factory=set)
    modules: dict[str, str] = field(default_factory=dict)  # local alias -> module
    names: dict[str, str] = field(default_factory=dict)  # local name -> module.attr
    attrs: set[tuple[str, str]] = field(default_factory=set)  # (`alias`, `attr`) of alias.attr
    _parents: dict[ast.AST, ast.AST] | None = None

    @property
    def parents(self) -> dict[ast.AST, ast.AST]:
        """Each node's parent, mapped on first use: only a module that holds a fence site or
        calls a listed write needs it."""
        if self._parents is None:
            self._parents = {c: n for n in ast.walk(self.tree) for c in ast.iter_child_nodes(n)}
        return self._parents

    def imports(self, owner: str) -> bool:
        """Whether this module is `owner`, or binds it or a name from it."""
        return (
            self.name == owner
            or owner in self.modules.values()
            or any(v.rpartition(".")[0] == owner for v in self.names.values())
        )

    def resolve(self, node: ast.expr) -> str | None:
        """`module.attr` that a Name or an `alias.attr` names, or None."""
        if isinstance(node, ast.Name):
            if node.id in self.names:
                return self.names[node.id]
            if node.id in self.functions:
                return f"{self.name}.{node.id}"
            return None
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            module = self.modules.get(node.value.id)
            return f"{module}.{node.attr}" if module else None
        return None

    def enclosing(self, node: ast.AST) -> str | None:
        """The qualified name of the outermost function (or method) holding `node`."""
        found = None
        while node in self.parents:
            node = self.parents[node]
            if isinstance(node, Def) and _qualname(self, node) is not None:
                found = _qualname(self, node)
        return found


def _qualname(module: Module, node: Def) -> str | None:
    for qual, fn in module.functions.items():
        if fn is node:
            return qual
    return None


def _names(node: ast.AST) -> set[str]:
    return {
        n.id if isinstance(n, ast.Name) else n.attr
        for n in ast.walk(node)
        if isinstance(n, (ast.Name, ast.Attribute))
    }


def parse(sources: Mapping[str, str]) -> dict[str, Module]:
    """`sources` (module name -> text) parsed, their imports resolved among themselves and
    the repository's files."""
    parsed = {}
    for name, text in sources.items():
        tree = ast.parse(text)
        module = Module(name, tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                module.attrs.add((node.value.id, node.attr))
        for node in tree.body:
            if isinstance(node, Def):
                module.functions[node.name] = node
            elif isinstance(node, ast.ClassDef):
                for item in node.body:
                    if isinstance(item, Def):
                        module.functions[f"{node.name}.{item.name}"] = item
                    else:
                        module.top_refs |= _names(item)
            else:
                module.top_refs |= _names(node)
        for qual, fn in module.functions.items():
            module.refs[qual] = _names(fn) - {fn.name}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.asname:
                        module.modules[alias.asname] = alias.name
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                if node.level:
                    parts = name.split(".")[: -node.level]
                    base = ".".join([*parts, base] if base else parts)
                for alias in node.names:
                    local, dotted = alias.asname or alias.name, f"{base}.{alias.name}"
                    if dotted in sources or _module_file(dotted):
                        module.modules[local] = dotted
                    else:
                        module.names[local] = dotted
        parsed[name] = module
    return parsed


@cache
def _module_file(dotted: str) -> bool:
    path = REPO.joinpath(*dotted.split("."))
    return path.with_suffix(".py").is_file() or (path / "__init__.py").is_file()


def _calls(module: Module, target: str) -> Iterator[ast.Call]:
    for node in ast.walk(module.tree):
        if isinstance(node, ast.Call) and module.resolve(node.func) == target:
            yield node


def _helpers(module: Module, qual: str) -> set[str]:
    """`qual` and the functions of its module it reaches, by name or attribute name."""
    seen, todo = {qual}, [qual]
    while todo:
        refs = module.refs[todo.pop()]
        for other in module.functions:
            if other not in seen and other.rpartition(".")[2] in refs:
                seen.add(other)
                todo.append(other)
    return seen


def _unlisted_on_the_way(module: Module, qual: str, listed: set[str]) -> set[str] | None:
    """The unlisted functions of `module` on the paths to `qual`, `qual` included, when only
    listed functions reach it, else None: every unlisted function on a path to it has
    callers in the module and is not referenced at its top level, and a listed function is
    among them, since functions that only call each other reach nothing."""
    seen, todo, unlisted, from_listed = {qual}, [qual], set(), False
    while todo:
        current = todo.pop()
        if f"{module.name}.{current}" in listed:
            from_listed = True
            continue
        unlisted.add(current)
        simple = current.rpartition(".")[2]
        callers = [q for q, refs in module.refs.items() if q != current and simple in refs]
        if simple in module.top_refs or not callers:
            return None
        todo.extend(q for q in callers if q not in seen)
        seen.update(callers)
    return unlisted if from_listed else None


def _references(modules: Mapping[str, Module], dotted: str) -> Iterator[str]:
    """The modules other than its own that reference `dotted` (`module.attr`)."""
    owner, _, attr = dotted.rpartition(".")
    for module in modules.values():
        if module.name == owner:
            continue
        if any(target == dotted for target in module.names.values()):
            yield module.name
            continue
        aliases = {a for a, m in module.modules.items() if m == owner}
        if any((alias, attr) in module.attrs for alias in aliases):
            yield module.name


def _conn_param(fn: Def) -> int | None:
    params = [a.arg for a in [*fn.args.posonlyargs, *fn.args.args]]
    return params.index("conn") if "conn" in params else None


def _fenced_conn(module: Module, call: ast.Call, arg: ast.expr) -> bool:
    """`arg` is the name an enclosing `async with election_fence.transaction() as` binds."""
    if not isinstance(arg, ast.Name):
        return False
    node: ast.AST = call
    while node in module.parents:
        node = module.parents[node]
        if isinstance(node, ast.AsyncWith):
            for item in node.items:
                if (
                    isinstance(item.context_expr, ast.Call)
                    and module.resolve(item.context_expr.func) == f"{FENCE}.transaction"
                    and isinstance(item.optional_vars, ast.Name)
                    and item.optional_vars.id == arg.id
                ):
                    return True
    return False


def census(
    modules: Mapping[str, Module],
    leader_writes: Mapping[str, tuple[str, ...]],
    not_picks: Mapping[str, str],
    unfenced: Mapping[str, str],
) -> list[str]:
    """What breaks rules (1)-(6) in `modules`, one line each."""
    problems = []
    listed = set(leader_writes)
    sites: dict[str, set[str]] = {}  # module -> functions holding a fence site
    for module in modules.values():
        if module.name == FENCE or not module.imports(FENCE):
            continue
        for call in _calls(module, f"{FENCE}.fence_args"):
            parent = module.parents.get(call)
            pooled = module.parents.get(parent) if isinstance(parent, ast.Starred) else None
            if not (
                isinstance(pooled, ast.Call)
                and parent in pooled.args
                and module.resolve(pooled.func) in {f"{PG}.{p}" for p in POOLED}
            ):
                problems.append(f"(1) {module.name}:{call.lineno}: fence_args() not pooled")
        for target in ("fence_args", "transaction"):
            for call in _calls(module, f"{FENCE}.{target}"):
                qual = module.enclosing(call)
                if qual is None:
                    problems.append(f"(2) {module.name}:{call.lineno}: {target} in no function")
                    continue
                sites.setdefault(module.name, set()).add(qual)
                if f"{module.name}.{qual}" in listed:
                    continue
                on_the_way = _unlisted_on_the_way(module, qual, listed)
                if on_the_way is None:
                    problems.append(f"(2) {module.name}.{qual}: no listed function reaches it")
                    continue
                for f in sorted(on_the_way):
                    # A module that references a method's class can call the method.
                    if any(_references(modules, f"{module.name}.{f.partition('.')[0]}")):
                        problems.append(f"(2) {module.name}.{f}: another module references it")
    for dotted in sorted(listed):
        owner, _, qual = dotted.rpartition(".")
        module = modules.get(owner)
        if module is None or qual not in module.functions:
            problems.append(f"{dotted}: no such function")
            continue
        fn, reach = module.functions[qual], _helpers(module, qual)
        reaches_fence = bool(reach & sites.get(owner, set()))
        reaches_listed = any(
            module.resolve(n) in listed - {dotted}
            for f in reach
            for n in ast.walk(module.functions[f])
            if isinstance(n, (ast.Name, ast.Attribute))
        )
        on_conn_only = _conn_param(fn) is not None and not any(
            module.resolve(n.func) in {f"{PG}.{p}" for p in POOLED | OPENS}
            for n in ast.walk(fn)
            if isinstance(n, ast.Call)
        )
        if not (reaches_fence or reaches_listed or on_conn_only):
            problems.append(f"(3) {dotted}: reaches no fence")
        for opener in OPENS:
            for call in _calls(module, f"{PG}.{opener}"):
                if (f := module.enclosing(call)) in reach:
                    problems.append(f"(4) {dotted}: {owner}.{f} opens pg.{opener}(")
        callers = {owner, *leader_writes[dotted]}
        for other in _references(modules, dotted):
            if other not in callers:
                problems.append(f"(5) {dotted}: referenced from {other}")
    owners = {dotted.rpartition(".")[0] for dotted in listed}
    for module in modules.values():
        if not any(module.imports(owner) for owner in owners):
            continue
        for call in (n for n in ast.walk(module.tree) if isinstance(n, ast.Call)):
            target = module.resolve(call.func)
            if target not in listed:
                continue
            owner, _, qual = target.rpartition(".")
            index = _conn_param(modules[owner].functions[qual])
            if index is None:
                continue
            given = [k.value for k in call.keywords if k.arg == "conn"]
            if index < len(call.args):
                given.append(call.args[index])
            for arg in given:
                if not _fenced_conn(module, call, arg):
                    problems.append(
                        f"(4) {module.name}:{call.lineno}: {target} gets a conn no "
                        "election_fence.transaction() binds"
                    )
    for dotted in sorted(not_picks):
        owner, _, name = dotted.rpartition(".")
        module = modules.get(owner)
        sent = module is not None and any(
            name in module.refs[f]
            for qual in module.functions
            if f"{owner}.{qual}" in listed
            for f in _helpers(module, qual)
        )
        if dotted not in listed and dotted not in unfenced and not sent:
            problems.append(f"(6) {dotted}: neither listed nor in UNFENCED_LEADER_WRITES")
    return problems


@cache
def _tree() -> dict[str, Module]:
    """The scanned modules a rule can apply to. One whose text names neither
    `election_fence` nor the module of a listed write or a NOT_PICKS entry holds no fence
    site and references none of them, so it is not parsed."""
    owners = {d.rpartition(".")[0] for d in [*registry.LEADER_WRITES, *registry.NOT_PICKS]}
    words = {"election_fence", *(owner.rpartition(".")[2] for owner in owners)}
    sources = {}
    for top in SCANNED:
        for path in sorted((REPO / top).rglob("*.py")):
            parts = path.relative_to(REPO).with_suffix("").parts
            if parts[-1] == "__init__":
                parts = parts[:-1]
            name, text = ".".join(parts), path.read_text()
            if name in owners or any(word in text for word in words):
                sources[name] = text
    return parse(sources)


def _resolve(dotted: str) -> object:
    parts = dotted.split(".")
    for cut in range(len(parts) - 1, 0, -1):
        try:
            found: object = importlib.import_module(".".join(parts[:cut]))
        except ImportError:
            continue
        for attr in parts[cut:]:
            found = getattr(found, attr)
        return found
    raise ImportError(dotted)


def test_the_tree_keeps_the_census() -> None:
    problems = census(
        _tree(),
        registry.LEADER_WRITES,
        registry.NOT_PICKS,
        registry.UNFENCED_LEADER_WRITES,
    )
    assert not problems, "\n".join(problems)


def test_every_named_write_resolves_and_sits_in_one_map() -> None:
    assert not set(registry.LEADER_WRITES) & set(registry.UNFENCED_LEADER_WRITES)
    for dotted in registry.LEADER_WRITES:
        assert callable(_resolve(dotted)), dotted
    for dotted in registry.UNFENCED_LEADER_WRITES:
        _resolve(dotted)
    for callers in registry.LEADER_WRITES.values():
        for caller in callers:
            importlib.import_module(caller)


def test_the_helpers_the_listed_writes_reach_pass() -> None:
    tree = _tree()
    listed = set(registry.LEADER_WRITES)
    for owner, qual in (
        ("server.core.leases", "_Rows.sweep"),
        ("server.erasure.store.pg_ledger", "_upsert"),
        ("server.core.org_registry", "_sweep"),
        ("server.erasure.app.org_delete", "_pg_batches"),
    ):
        assert _unlisted_on_the_way(tree[owner], qual, listed) is not None, f"{owner}.{qual}"


# A small tree for the census's refusals: a store, a worker and a CLI.
_STORE = """
from server.core import election_fence, pg

STATEMENT = "DELETE ... SKIP LOCKED"


async def sweep() -> None:
    await pg.execute(STATEMENT, *election_fence.fence_args())


async def save(record, conn=None) -> None:
    if conn is not None:
        await conn.execute("UPDATE")
    else:
        await pg.execute("UPDATE", *election_fence.fence_args())


async def raise_quiet(conn, org) -> None:
    await conn.execute("UPDATE", org)
"""
_WORKER = """
from server.core import election_fence
from fake import store


async def run() -> None:
    await store.sweep()
    async with election_fence.transaction() as conn:
        await store.raise_quiet(conn, "o")
        await store.save(None, conn)
"""
_LISTED = {
    "fake.worker.run": (),
    "fake.store.sweep": ("fake.worker",),
    "fake.store.save": ("fake.worker",),
    "fake.store.raise_quiet": ("fake.worker",),
}


def _problems(
    store: str = _STORE,
    worker: str = _WORKER,
    *,
    extra: Mapping[str, str] | None = None,
    listed: Mapping[str, tuple[str, ...]] = _LISTED,
    not_picks: Mapping[str, str] | None = None,
) -> list[str]:
    sources = {"fake.store": store, "fake.worker": worker, **(extra or {})}
    return census(parse(sources), listed, not_picks or {"fake.store.STATEMENT": "x"}, {})


def test_the_small_tree_keeps_the_census() -> None:
    assert _problems() == []


def test_a_fence_outside_a_pooled_call_is_refused() -> None:
    store = _STORE.replace(
        "await pg.execute(STATEMENT, *election_fence.fence_args())",
        "args = election_fence.fence_args()\n    await pg.execute(STATEMENT, *args)",
    )
    assert any(p.startswith("(1) fake.store:") for p in _problems(store))


def test_a_fence_no_listed_function_reaches_is_refused() -> None:
    store = _STORE + (
        "\n\nasync def _orphan() -> None:\n"
        "    await pg.execute('DELETE', *election_fence.fence_args())\n"
    )
    assert "(2) fake.store._orphan: no listed function reaches it" in _problems(store)
    reached = store + "\n\nasync def outer() -> None:\n    await _orphan()\n"
    listed = {**_LISTED, "fake.store.outer": ("fake.worker",)}
    assert _problems(reached, listed=listed) == []


def test_a_fence_only_its_own_cycle_reaches_is_refused() -> None:
    store = _STORE + (
        "\n\nasync def _ping(n) -> None:\n"
        "    await pg.execute('DELETE', *election_fence.fence_args())\n"
        "    await _pong(n)\n"
        "\n\nasync def _pong(n) -> None:\n    await _ping(n - 1)\n"
    )
    assert "(2) fake.store._ping: no listed function reaches it" in _problems(store)
    reached = store + "\n\nasync def outer() -> None:\n    await _pong(3)\n"
    listed = {**_LISTED, "fake.store.outer": ("fake.worker",)}
    assert _problems(reached, listed=listed) == []


def test_a_fence_another_module_can_reach_on_the_way_is_refused() -> None:
    store = _STORE + (
        "\n\nasync def tidy() -> None:\n    await _mid()\n"
        "\n\nasync def _mid() -> None:\n    await _Rows().drop()\n"
        "\n\nclass _Rows:\n    async def drop(self) -> None:\n"
        "        await pg.execute('DELETE', *election_fence.fence_args())\n"
    )
    listed = {**_LISTED, "fake.store.tidy": ("fake.worker",)}
    assert _problems(store, listed=listed) == []
    for call, refused in (("_mid()", "_mid"), ("_Rows().drop()", "_Rows.drop")):
        cli = f"from fake import store\n\n\nasync def main() -> None:\n    await store.{call}\n"
        problems = _problems(store, listed=listed, extra={"fake.cli": cli})
        assert problems == [f"(2) fake.store.{refused}: another module references it"]


def test_a_listed_write_that_reaches_no_fence_is_refused() -> None:
    store = _STORE + "\n\nasync def bare() -> None:\n    await pg.execute('DELETE')\n"
    listed = {**_LISTED, "fake.store.bare": ()}
    assert "(3) fake.store.bare: reaches no fence" in _problems(store, listed=listed)


def test_a_listed_write_that_opens_a_transaction_is_refused() -> None:
    store = _STORE.replace(
        "async def sweep() -> None:\n",
        "async def sweep() -> None:\n    async with pg.transaction() as c:\n        pass\n",
    )
    assert any(p.startswith("(4) fake.store.sweep: ") for p in _problems(store))


def test_a_conn_from_an_unfenced_transaction_is_refused() -> None:
    worker = _WORKER.replace(
        "async with election_fence.transaction() as conn:",
        "async with pg.transaction() as conn:",
    ).replace("from server.core import election_fence", "from server.core import pg")
    problems = _problems(worker=worker)
    assert sum("gets a conn no election_fence.transaction() binds" in p for p in problems) == 2


def test_a_reference_from_an_unlisted_module_is_refused() -> None:
    cli = "from fake import store\n\n\nasync def main() -> None:\n    await store.sweep()\n"
    assert "(5) fake.store.sweep: referenced from fake.cli" in _problems(extra={"fake.cli": cli})


def test_a_skip_locked_holder_neither_listed_nor_named_is_refused() -> None:
    not_picks = {"fake.store.STATEMENT": "x", "fake.store.OTHER": "y"}
    problems = _problems(not_picks=not_picks)
    assert problems == ["(6) fake.store.OTHER: neither listed nor in UNFENCED_LEADER_WRITES"]
