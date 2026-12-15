"""context.pack reads its `session_id` as the session that reads, not as a row filter: the
memories, decisions and procedures sections return what earlier sessions wrote, and keep
to the request's session only under an own_session read scope (the request's, or the
token's ceiling). The namespace and user bounds are the search's own."""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace as NS
from typing import Any

import pytest
from pydantic import ValidationError

from server.auth.context import current_auth, set_current_auth
from server.auth.jwt import AuthInfo
from server.core.errors import AuthInsufficientError, IdentityIncompleteError
from server.identity.domain.read_scope import pin_read_filters
from server.memory.api.models_context import ContextPackInput
from server.memory.api.models_search import MemorySearchOutput
from server.memory.api.ops_context import context_pack
from server.memory.app.context_pack import handle_context_pack
from server.memory.app.search.sql import _read_scope_where
from server.memory.app.search.telemetry import _ledger_session
from server.transport import gates

# What the prompt hook asks for (`recallBody` in the plugin's lib/prompt-recall.mjs).
_RECALL = ["memories", "decisions", "procedures"]

# (namespace, user_id, session_id, memory_key, text)
_ROWS = [
    ("ns", "u1", "s-a", "fix/a", "parse_http_date hard-coded two-digit years"),
    ("ns", "u1", "s-b", "fix/b", "the reading session's own note"),
    ("ns", "u2", "s-c", "fix/c", "another user's fix record"),
    ("other", "u1", "s-a", "fix/d", "a fix record in another namespace"),
]


def _token(**claims: Any) -> AuthInfo:
    return AuthInfo(
        subject="sa:bot",
        org="o",
        namespaces=("ns",),
        roles=(),
        is_service_account=True,
        **claims,
    )


def _install(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """A memory.search over `_ROWS` that resolves its read scope as the handler does
    (`pin_read_filters`) and keeps the rows its statements would (`_read_scope_where`:
    the namespace, then the user and session when the resolved input names one). Returns
    the resolved inputs it saw."""
    seen: list[Any] = []

    async def _search(input: Any) -> Any:
        scoped, _ = pin_read_filters(input, current_auth())
        seen.append(scoped)
        hits = [
            NS(
                namespace=ns,
                memory_key=key,
                content_excerpt=text,
                source="fact",
                source_resource_id="",
                rank_score=0.9,
                temporal_anchor="",
                valid_at="",
                memory_type="semantic",
                _row_tags=(),
            )
            for ns, user, session, key, text in _ROWS
            if ns == scoped.namespace
            and scoped.user_id in (None, user)
            and scoped.session_id in (None, session)
        ]
        return MemorySearchOutput.model_construct(
            results=hits,
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.7,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    async def _no_procedures(input: Any) -> Any:
        return NS(matches=[])

    async def _no_actors(*a: Any, **k: Any) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    monkeypatch.setattr("server.memory.app.procedure.handle_procedure_match", _no_procedures)
    monkeypatch.setattr("server.memory.store.actors_by_key", _no_actors)
    return seen


def _pack(auth: AuthInfo | None = None, **fields: Any) -> Any:
    """One context.pack admitted as a transport admits it: the read scope resolved and
    bound for the token (`gates.read_scope`), then the handler."""

    async def _call() -> Any:
        set_current_auth(auth)  # this task's context only
        body = {
            "org": "o",
            "namespace": "ns",
            "agent": "claude-code",
            "query": "two-digit years in parse_http_date",
            "mode": "task",
            "only_sections": _RECALL,
            **fields,
        }
        return await handle_context_pack(
            gates.read_scope(context_pack, auth, ContextPackInput(**body))
        )

    return asyncio.run(_call())


@pytest.mark.parametrize("user_id", ["u1", "-"])
def test_a_new_session_recalls_what_an_earlier_session_wrote(
    monkeypatch: pytest.MonkeyPatch, user_id: str
) -> None:
    """The prompt hook's request: it names its own, new session and no read scope."""
    seen = _install(monkeypatch)
    out = _pack(user_id=user_id, session_id="s-new", run_id="cc-s-new")

    assert "parse_http_date hard-coded two-digit years" in out.sections["memories"]
    assert "memory:ns/fix/a" in out.section_meta["memories"]["citations"]
    (search,) = seen
    assert search.session_id is None and search.read_scope == "namespace"
    assert not any("session_id" in p for p in _read_scope_where(search, {}))
    # The same search, field for field, as a request that names no session.
    out_unnamed = _pack(user_id=user_id)
    assert search.model_dump() == seen[1].model_dump()
    assert out.sections == out_unnamed.sections
    # The ledger rows still name the session that read.
    assert _ledger_session(search) == "s-new" and _ledger_session(seen[1]) is None


def test_a_named_user_still_reads_only_that_users_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    body = _pack(user_id="u1", session_id="s-new").sections["memories"]
    assert "fix/a" in body and "fix/b" in body
    assert "fix/c" not in body, "another user's row"
    assert "fix/d" not in body, "another namespace's row"


def test_the_keys_a_caller_holds_go_to_the_search(monkeypatch: pytest.MonkeyPatch) -> None:
    """The search drops them before it cuts its hits (`_drop_excluded_keys`), so the pack
    names them to it and trims nothing itself."""
    seen = _install(monkeypatch)
    _pack(exclude_keys=["repo:abc/test-cost/pytest"])
    _pack()
    assert [s.exclude_keys for s in seen] == [["repo:abc/test-cost/pytest"], []]
    # The search's own bound, so the pack never hands it a list it refuses.
    with pytest.raises(ValidationError):
        _pack(exclude_keys=[f"k{i}" for i in range(201)])


@pytest.mark.parametrize(
    ("auth", "read_scope"),
    [(None, "own_session"), (_token(read_scope="own_session"), "namespace")],
    ids=["the request's scope", "the token's ceiling"],
)
def test_an_own_session_read_keeps_to_its_session(
    monkeypatch: pytest.MonkeyPatch, auth: AuthInfo | None, read_scope: str
) -> None:
    seen = _install(monkeypatch)
    out = _pack(auth, user_id="u1", session_id="s-b", read_scope=read_scope)

    body = out.sections["memories"]
    assert "fix/b" in body
    assert "fix/a" not in body, "an earlier session's row under own_session"
    (search,) = seen
    assert (search.read_scope, search.user_id, search.session_id) == ("own_session", "u1", "s-b")
    assert "e.session_id = {rs_session_id:String}" in _read_scope_where(search, {})
    # A session that wrote nothing reads nothing.
    assert (
        "memories"
        not in _pack(auth, user_id="u1", session_id="s-new", read_scope=read_scope).sections
    )


def test_an_own_user_read_names_a_session_without_narrowing_to_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _install(monkeypatch)
    out = _pack(_token(read_scope="own_user"), user_id="u2", session_id="s-new")

    body = out.sections["memories"]
    assert "fix/c" in body and "fix/a" not in body
    assert (seen[0].read_scope, seen[0].user_id, seen[0].session_id) == ("own_user", "u2", None)
    assert _ledger_session(seen[0]) == "s-new", "kept through the scope's copy of the input"


def test_the_scope_refusals_are_the_gates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Naming a session opens nothing the token's read scope closes."""
    _install(monkeypatch)
    with pytest.raises(AuthInsufficientError):  # a pinned token naming another user
        _pack(_token(read_user_id="u1"), user_id="u2", session_id="s-new")
    with pytest.raises(IdentityIncompleteError):  # an own_user token naming no user
        _pack(_token(read_scope="own_user"), session_id="s-new")
    with pytest.raises(IdentityIncompleteError):  # own_session naming no session
        _pack(user_id="u1", read_scope="own_session")


def test_a_pinned_token_reads_its_users_rows_from_any_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch)
    body = _pack(_token(read_user_id="u2"), session_id="s-new").sections["memories"]
    assert "fix/c" in body and "fix/a" not in body


def test_the_exposure_row_names_the_session_that_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ledger a session-keyed breadth policy counts: a pack's search across sessions is
    filed under the reading session, an own_session search under the one it is bound to."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import telemetry

    rows: list[dict[str, Any]] = []
    monkeypatch.setattr(
        "server.memory.app.exposure_ledger.record_exposure", lambda **kw: rows.append(kw)
    )
    hits = [NS(memory_key="fix/a")]
    across = MemorySearchInput(org="o", namespace="ns", query="q")
    across._reader_session_id = "s-new"
    telemetry._schedule_exposure(across, hits)
    telemetry._schedule_exposure(
        MemorySearchInput(org="o", namespace="ns", query="q", session_id="s-b"), hits
    )
    telemetry._schedule_exposure(MemorySearchInput(org="o", namespace="ns", query="q"), hits)

    assert [r["session_id"] for r in rows] == ["s-new", "s-b", None]
    assert all(r["keys"] == ["fix/a"] for r in rows)


def _procedure_rows(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The real procedure.match over one procedure written under session s-a: its search
    finds the key, and the body read keeps a named session the way
    `server.memory.store.reads.get_many_by_keys` does (under the wildcard agent "-" opens
    the session axis; any other value filters). Returns the identities it read under."""
    from tests.unit.test_procedure_ops import _value

    seen: list[Any] = []

    async def _search(input: Any) -> Any:
        return MemorySearchOutput.model_construct(
            results=[NS(namespace="ns", memory_key="p:deploy", similarity=0.9)]
        )

    async def _rows(ident: Any, keys: list[str], **kw: Any) -> list[Any]:
        seen.append(ident)
        open_session = ident.session_id == "*" or (ident.agent == "*" and ident.session_id == "-")
        if not (open_session or ident.session_id == "s-a"):
            return []
        return [
            NS(
                memory_key=k,
                value=_value("deploy"),
                expires_at=None,
                tags=[],
                session_id="s-a",
                created_at=datetime(2026, 9, 1),
            )
            for k in keys
        ]

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    monkeypatch.setattr("server.memory.store.get_many_by_keys", _rows)
    return seen


def test_a_new_session_is_shown_a_procedure_an_earlier_session_wrote(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _procedure_rows(monkeypatch)
    out = _pack(session_id="s-new", only_sections=["procedures"])

    assert out.procedure_keys == ["p:deploy"]
    assert out.section_meta["procedures"]["citations"] == ["procedure:ns/p:deploy"]
    assert [i.session_id for i in seen] == ["-"]


def test_an_own_session_read_is_shown_only_its_sessions_procedures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _procedure_rows(monkeypatch)
    fields = {"user_id": "u1", "read_scope": "own_session", "only_sections": ["procedures"]}

    assert _pack(session_id="s-new", **fields).procedure_keys == []
    assert _pack(session_id="s-a", **fields).procedure_keys == ["p:deploy"]
    assert [i.session_id for i in seen] == ["s-new", "s-a"]
