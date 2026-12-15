"""Both storage authorities admit a memory write through one function, so the checks
run in one order and a check added later cannot be added to one authority only."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from server.core import content_keys
from server.memory import store
from server.memory.domain.admission import admit
from server.memory.domain.proposal_review import enforce_review, reviewed_changes
from server.memory.domain.suite_gate import SuiteAnswer
from server.memory.store.rows import identity_key
from tests.unit.memory_rows import CONTENT_KEY, sealed
from tests.unit.test_memory_verify import _row

ROOT = Path(__file__).resolve().parents[2]
WRITE_FENCE = ROOT / "server/memory/store/write_fence.py"
PG_MEMORY = ROOT / "server/memory/store/pg_memory.py"
ADMISSION = ROOT / "server/memory/domain/admission.py"
PROPOSAL_REVIEW = ROOT / "server/memory/domain/proposal_review.py"


def function(path: Path, name: str) -> ast.AsyncFunctionDef:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.AsyncFunctionDef) and node.name == name:
            return node
    raise AssertionError(f"{path.name} defines no {name}")


def calls(node: ast.AST, name: str) -> list[ast.Call]:
    """Every call of `name`, as a bare name or as an attribute, in source order."""
    found = [
        n
        for n in ast.walk(node)
        if isinstance(n, ast.Call)
        and (
            (isinstance(n.func, ast.Name) and n.func.id == name)
            or (isinstance(n.func, ast.Attribute) and n.func.attr == name)
        )
    ]
    return sorted(found, key=lambda n: (n.lineno, n.col_offset))


def test_both_commit_functions_call_admit() -> None:
    """Fails when a commit function drops its admission, or when the ClickHouse one
    admits after it marked its holders as owing an insert."""
    checked_write = function(WRITE_FENCE, "checked_write")
    commit_versions = function(PG_MEMORY, "commit_versions")
    assert len(calls(checked_write, "admit")) == 1
    assert len(calls(commit_versions, "admit")) == 1
    marks = calls(checked_write, "mark")
    assert marks, "checked_write no longer marks its holders"
    assert calls(checked_write, "admit")[0].lineno < marks[0].lineno


def _raises_of(node: ast.AST, name: str) -> list[ast.Raise]:
    """Every `raise <name>` under `node`, in source order."""
    found = [
        n
        for n in ast.walk(node)
        if isinstance(n, ast.Raise) and isinstance(n.exc, ast.Name) and n.exc.id == name
    ]
    return sorted(found, key=lambda n: n.lineno)


def test_both_commit_functions_admit_before_they_tell_a_refused_value() -> None:
    """Fails when a commit function tells what the refused-value check answers before
    its admission, so a writer the review rule turns away learns what the namespace
    refuses; or when the Postgres one makes the check's reads after it judged its heads,
    writes its rows (and takes its namespaces' generations, which only its write
    statement does) for a commit that holds a refusal, or records refusals before it
    raised that answer."""
    checked_write = function(WRITE_FENCE, "checked_write")
    (told,) = calls(checked_write, "check_clickhouse")
    assert calls(checked_write, "admit")[0].lineno < told.lineno

    commit_versions = function(PG_MEMORY, "commit_versions")
    assert not calls(commit_versions, "check_postgres"), "the answer is raised where it is read"
    assert len(calls(function(PG_MEMORY, "_held_refusal"), "check_postgres")) == 1
    (stale,) = calls(commit_versions, "_refuse_stale_rows")
    (read,) = calls(commit_versions, "_held_refusal")
    (judge,) = calls(commit_versions, "_judge")
    (write,) = calls(commit_versions, "_write")
    taker = function(PG_MEMORY, "_write")
    module = ast.parse(PG_MEMORY.read_text())
    writes = [c.lineno for c in calls(module, "fetch") if ast.unparse(c.args[0]) == "_WRITE"]
    assert len(writes) == 1 and taker.lineno < writes[0] <= (taker.end_lineno or 0), (
        "a generation is taken outside _write"
    )
    (admission,) = calls(commit_versions, "admit")
    (raised,) = _raises_of(commit_versions, "refused")
    (recorded,) = calls(commit_versions, "record_postgres")
    order = [stale, read, judge, admission, raised, recorded, write]
    assert [n.lineno for n in order] == sorted(n.lineno for n in order)
    held = next(
        n
        for n in ast.walk(commit_versions)
        if isinstance(n, ast.Assign) and isinstance(n.value, ast.Await) and n.value.value is read
    )
    assert [ast.unparse(t) for t in held.targets] == ["refused"]


class _Conn:
    """A Postgres connection that answers a commit's statements and keeps the order they
    were sent in. `refused`: the refused-value read finds the row's value; `erasure`:
    it lists an unfinished erasure of the row's namespace."""

    def __init__(self, head: dict[str, Any], *, refused: bool, erasure: bool) -> None:
        self.head, self.refused, self.erasure = head, refused, erasure
        self.sent: list[str] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append(sql)
        if sql == content_keys._READ_KEYS:
            return [
                {"org": o, "namespace": n, "key_id": k, "key": bytes(32)}
                for o, n, k in zip(*args, strict=True)
            ]
        if "AS found" in sql:
            return [{"found": True}] if self.refused else []
        if "loom.memory_refusals" in sql:
            rows = []
            if self.refused:
                # The namespace's own scope holds a deleted value.
                rows.append({"held_kind": "namespace", "holder": "", "kind": "value", "units": 0})
            if self.erasure:
                rows.append({"units": -1, "erasure_type": "namespace", "erasure_value": "ns"})
            return rows
        if "loom.memory_current c" in sql:
            stored = {"row": sealed(self.head), "content_key": CONTENT_KEY}
            return [{**self.head, **stored, "seq": 5, "generations": [5]}]
        return [{"written": True, "idempotency_held": False, "org": None}]

    async def fetchval(self, sql: str, *args: Any) -> bool:
        self.sent.append(sql)
        return "pg_try_advisory" in sql

    async def execute(self, sql: str, *args: Any) -> None:
        self.sent.append(sql)


async def _commit(
    monkeypatch: pytest.MonkeyPatch, writer: str, *, refused: bool = False, erasure: bool = False
) -> tuple[list[str], BaseException | None]:
    """Commit new served content over a served head of the shared scope, in a namespace
    whose review rule is on: the statements sent, and what the commit raised."""
    from contextlib import asynccontextmanager

    from server.core import pg
    from server.core.errors import LoomServerError
    from server.memory.domain import review_policy
    from server.memory.store import pg_memory

    head = _row()
    conn = _Conn(
        pg_memory.encode_row(store.build_memory_version_row(head)), refused=refused, erasure=erasure
    )

    @asynccontextmanager
    async def transaction() -> Any:
        yield conn

    monkeypatch.setattr(pg, "transaction", transaction)
    new = store.build_memory_version_row(head, value="new content", version=head.version + 1)
    try:
        await pg_memory.commit_versions(
            [new], [{}], writer=writer, rules={("o", "ns"): review_policy.INDEPENDENT}
        )
    except LoomServerError as e:
        return conn.sent, e
    return conn.sent, None


def _wrote(sent: list[str]) -> list[str]:
    """The statements of `sent` that write: a row, or a generation's advance."""
    from server.memory.store import pg_memory

    return [
        sql
        for sql in sent
        if sql.lstrip().startswith(("INSERT", "UPDATE", "DELETE")) or sql == pg_memory._WRITE
    ]


@pytest.mark.parametrize("answer", ["refused", "erasure"])
async def test_a_postgres_commit_tells_the_review_rule_before_a_refused_value(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    """A write that earns the review rule's refusal and the refused-value check's (a
    value a deletion refused, 422; an unfinished erasure of the namespace, 503). Fails
    when the writer who is not a person is told the check's answer, when a person is
    not, when the check is skipped, when its reads come after the heads are judged, or
    when either refused commit takes a generation or stores a row."""
    from server.core.errors import AuthInsufficientError, BackendUnavailableError, ValidationError
    from server.memory.store import pg_memory

    def _first(sent: list[str], part: str) -> int:
        return next(i for i, sql in enumerate(sent) if part in sql)

    # A person's commit the check passes stores its rows through the same statements,
    # the check's reads before the judgement and the write, its last statement, after it.
    sent, raised = await _commit(monkeypatch, "human:alice")
    assert raised is None
    assert _first(sent, "loom.memory_refusals") < sent.index(pg_memory._JUDGE)
    assert sent.index(pg_memory._JUDGE) < sent.index(pg_memory._WRITE) == len(sent) - 1

    found = {answer: True}
    sent, raised = await _commit(monkeypatch, "process:bot", **found)
    assert isinstance(raised, AuthInsufficientError), raised
    assert raised.extra == {"reason": "review_required"}
    assert _wrote(sent) == []
    assert _first(sent, "loom.memory_refusals") < sent.index(pg_memory._JUDGE)

    sent, raised = await _commit(monkeypatch, "human:alice", **found)
    if answer == "refused":
        assert isinstance(raised, ValidationError), raised
        assert raised.extra == {"reason": "forgotten"}
    else:
        assert isinstance(raised, BackendUnavailableError), raised
    assert _wrote(sent) == []
    assert pg_memory._JUDGE in sent, "the answer was told before the heads were judged"


def test_nothing_but_admit_calls_enforce_review() -> None:
    """Fails when a module calls or imports the permit check beside the admission: a
    second caller is a second order of the checks."""
    offenders: list[str] = []
    for path in sorted((ROOT / "server").rglob("*.py")):
        if path in (ADMISSION, PROPOSAL_REVIEW):
            continue
        tree = ast.parse(path.read_text())
        imported = any(
            isinstance(n, ast.ImportFrom) and any(a.name == "enforce_review" for a in n.names)
            for n in ast.walk(tree)
        )
        if imported or calls(tree, "enforce_review"):
            offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []
    assert calls(ast.parse(ADMISSION.read_text()), "enforce_review")


def _review_cases() -> list[tuple[str, dict[str, Any], dict[Any, Any], bool]]:
    """(name, row, heads, refused) for the permit's refusing and passing cases."""
    unreviewed = _row(status="proposed", requires_review=True)
    flagged = _row(status="superseded", requires_review=True)
    corrected = _row(status="rejected", requires_review=False)
    return [
        (
            "an unreviewed head activated",
            store.build_memory_version_row(
                unreviewed, status="active", version=unreviewed.version + 1
            ),
            {identity_key(unreviewed): unreviewed},
            True,
        ),
        (
            "a pending flag dropped",
            store.build_memory_version_row(
                flagged, status="active", requires_review=0, version=flagged.version + 1
            ),
            {identity_key(flagged): flagged},
            True,
        ),
        (
            "a rejected established fact corrected",
            store.build_memory_version_row(corrected, status="active", value="corrected"),
            {identity_key(corrected): corrected},
            False,
        ),
    ]


@pytest.mark.parametrize("case", _review_cases(), ids=lambda c: c[0])
def test_admit_refuses_what_enforce_review_refuses(
    case: tuple[str, dict[str, Any], dict[Any, Any], bool],
) -> None:
    """Fails when the admission passes a row the permit check refuses, or refuses one
    it passes. The suite answer names no pair of a required suite, so only the permit
    decides."""
    _, row, heads, refused = case
    answer = _uncovered(row)
    if refused:
        with pytest.raises(PermissionError):
            enforce_review([row], heads)
        with pytest.raises(PermissionError, match="independent human administrator"):
            admit([row], heads, writer="human:test", rules={}, suite=answer)
    else:
        enforce_review([row], heads)
        admit([row], heads, writer="human:test", rules={}, suite=answer)


def test_admit_passes_a_permitted_reviewed_change() -> None:
    """Fails when the admission refuses the one write a reviewer's permit allows."""
    head = _row(status="proposed", requires_review=True)
    accepted = store.build_memory_version_row(
        head, status="active", requires_review=0, version=head.version + 1
    )
    heads = {identity_key(head): head}
    with pytest.raises(PermissionError):
        admit([accepted], heads, writer="human:test", rules={}, suite=_uncovered(accepted))
    with reviewed_changes([head], [accepted]):
        enforce_review([accepted], heads)
        admit([accepted], heads, writer="human:test", rules={}, suite=_uncovered(accepted))


def test_an_empty_batch_is_admitted() -> None:
    admit([], {}, writer="human:test", rules={}, suite=SuiteAnswer())


def test_the_docstring_states_the_order() -> None:
    """Fails when the admission's docstring stops naming its three checks in order:
    the permit, the review rule, the required suite."""
    doc = admit.__doc__ or ""
    permit = doc.index("pending-content permit")
    rule = doc.index("review rule")
    suite = doc.index("required regression suite")
    assert permit < rule < suite


def test_a_check_is_a_required_keyword() -> None:
    """Fails when a check becomes optional: a commit function that left it out would
    pass its tests and skip the check on every write."""
    with pytest.raises(TypeError):
        admit([], {})  # type: ignore[call-arg]


def _uncovered(row: dict[str, Any]) -> SuiteAnswer:
    """An answer that every content of the row's key is covered by no required suite."""
    from server.memory.domain import suite_gate

    return SuiteAnswer(answered=frozenset(suite_gate.pairs([row])))
