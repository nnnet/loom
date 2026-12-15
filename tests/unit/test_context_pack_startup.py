"""context.pack mode=startup does a zero-query pins+recency recall — not a
paid semantic search. A session bootstrap should get useful memories from
cheap recency + pins without an embedding round-trip; real queries still go
through search (covered elsewhere)."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.memory.api.models_search import MemorySearchOutput
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl, run


def _no_clickhouse(monkeypatch: pytest.MonkeyPatch) -> None:
    """No ClickHouse in a unit test: every other section's read fails soft at once."""

    class _DeadCH:
        def __getattr__(self, _n: str) -> Any:
            async def _boom(*a: Any, **k: Any) -> Any:
                raise RuntimeError("no CH in unit test")

            return _boom

    monkeypatch.setattr("server.core.ch._ch", _DeadCH())


def _row(key: str, value: str, *, status: str = "active") -> SimpleNamespace:
    return SimpleNamespace(
        agent="a",
        user_id="-",
        session_id="-",
        memory_key=key,
        value=value,
        confidence=1.0,
        pinned=False,
        valid_at=None,
        created_at=datetime(2026, 1, 1),
        status=status,
        tags=[],
    )


def test_startup_pack_zero_query_recall(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    calls = {"pinned": 0, "recent": 0, "search": 0}

    async def _list(
        ident: Any,
        *,
        pinned_only: bool = False,
        order_by: str = "created_at_desc",
        limit: int = 200,
        **kw: Any,
    ) -> list[Any]:
        if pinned_only:
            calls["pinned"] += 1
            return [_row("pin1", "Pinned: dedupe with FINAL")]
        calls["recent"] += 1
        # rec list re-includes pin1 to prove dedup keeps it once.
        return [_row("rec1", "Recent A"), _row("pin1", "dup"), _row("rec2", "Recent B")]

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)

    _no_clickhouse(monkeypatch)

    async def _no_search(*a: Any, **k: Any) -> Any:  # must NOT be reached
        calls["search"] += 1
        raise AssertionError("startup recall must not call memory.search")

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _no_search)

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="",
                mode="startup",
                top_k=5,
            )
        )
    )

    assert out.sections.get("memories"), "startup pack recalled no memories"
    meta = out.section_meta["memories"]
    assert meta["recall_mode"] == "startup_pins_recency"
    assert meta["query_free"] is True
    assert calls["pinned"] == 1 and calls["recent"] == 1
    assert calls["search"] == 0, "zero-query startup must not run a paid search"
    assert "Pinned" in out.sections["memories"]  # pin surfaced, recency-merged


def test_startup_pack_without_query_serves_a_pinned_row_to_a_new_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What a coding plugin's new session asks for where its prompt recall follows: no
    query. The pack runs no search and no procedure match, and a pinned row is served
    ahead of newer ones, whatever the session's first prompt will ask."""
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    async def _list(ident: Any, *, pinned_only: bool = False, **kw: Any) -> list[Any]:
        if pinned_only:
            return [_row("conventions/format", "Run make format before committing.")]
        return [_row(f"notes/{n}", f"Newer note {n}.") for n in range(10)]

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)

    _no_clickhouse(monkeypatch)

    reached: list[str] = []

    def _unreached(name: str) -> Any:
        async def _call(*a: Any, **k: Any) -> Any:
            reached.append(name)
            raise AssertionError(f"{name} must not run")

        return _call

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _unreached("search"))
    monkeypatch.setattr(
        "server.memory.app.procedure.handle_procedure_match", _unreached("procedure match")
    )

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                session_id="s1",
                run_id="cc-s1",
                mode="startup",
                top_k=5,
                token_budget=1200,
                session_block="session:loom",
            )
        )
    )

    assert reached == []
    assert not {"decisions", "procedures"} & set(out.sections)
    assert out.section_meta["memories"]["recall_mode"] == "startup_pins_recency"
    pinned = out.rendered.index("Run make format before committing.")
    assert pinned < out.rendered.index("Newer note")
    assert out.section_meta["memories"]["source_count"] == 5


def _stored(
    key: str,
    value: str,
    age_s: int,
    *,
    namespace: str = "ns",
    status: str = "active",
    pinned: bool = False,
    expired: bool = False,
    ended: bool = False,
    anonymized: bool = False,
) -> str:
    """One `loom.memory` row written `age_s` seconds ago; an `expired` one expired a day
    ago, an `ended` one stopped being valid a day ago, an `anonymized` one is the shell an
    `anonymize` expiry leaves."""
    from server.memory.domain.expire_reasons import ANONYMIZED_REASON

    expires_at = "now() - INTERVAL 1 DAY" if expired else "NULL"
    valid_to = "now() - INTERVAL 1 DAY" if ended else "NULL"
    reason = ANONYMIZED_REASON if anonymized else ""
    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
        "memory_type, value, version, status, pinned, created_at, expires_at, valid_to, "
        f"redaction_reason) VALUES ('o', '{namespace}', 'a', '-', '-', '{key}', 'semantic', "
        f"'{value}', 1, '{status}', {int(pinned)}, now() - INTERVAL {age_s} SECOND, "
        f"{expires_at}, {valid_to}, '{reason}')"
    )


def _listing_on(monkeypatch: pytest.MonkeyPatch, path: Path, *rows: str) -> None:
    """`list_by_namespace` runs its own statements on clickhouse-local, against the real
    `loom.memory` table holding `rows`."""
    from server.memory import store as memory_repo

    ch = KeptCH(path, ddl("memory"))
    run(list(rows), "SELECT 1", path=path)
    listing = memory_repo.list_by_namespace

    async def _list(ident: Any, **kw: Any) -> list[Any]:
        return await listing(ident, ch=ch, **kw)

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)


def _startup_memories(
    monkeypatch: pytest.MonkeyPatch, path: Path, *rows: str
) -> tuple[str, dict[str, Any]]:
    """The memories section, and its meta, of a startup pack with no query whose listing
    runs its own statements on clickhouse-local against the real `loom.memory` table."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    _listing_on(monkeypatch, path, *rows)
    _no_clickhouse(monkeypatch)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", mode="startup", top_k=5)
        )
    )
    return out.sections.get("memories", ""), out.section_meta.get("memories", {})


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_startup_listing_serves_no_lapsed_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A row past its `expires_at` stays live until the expiry sweep reaches it, one past
    its `valid_to` stays live for good, and an `anonymize` expiry leaves a live shell. The
    listing leaves all three out, pinned or not, as a search does."""
    memories, meta = _startup_memories(
        monkeypatch,
        tmp_path,
        _stored("pins/expired", "Lapsed pin.", 10, pinned=True, expired=True),
        _stored("notes/expired", "Lapsed note.", 20, expired=True),
        _stored("pins/ended", "Lapsed validity pin.", 30, pinned=True, ended=True),
        _stored("notes/ended", "Lapsed validity note.", 40, ended=True),
        _stored("pins/shell", "[Lapsed shell]", 50, pinned=True, anonymized=True),
        _stored("pins/standing", "Run make format before committing.", 3600, pinned=True),
        _stored("notes/live", "The server listens on 7777.", 7200),
    )

    assert "Lapsed" not in memories
    assert "Run make format before committing." in memories
    assert "The server listens on 7777." in memories
    assert meta["source_count"] == 2


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_startup_listing_counts_only_rows_it_may_serve(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A duplicate, a superseded row and one on trial are never served, so they use up
    neither limit: five such newer pins leave an active pin its place, and ten such newer
    rows leave an active row its."""
    unserved = ("duplicate", "superseded", "proposed")
    memories, meta = _startup_memories(
        monkeypatch,
        tmp_path,
        *(
            _stored(
                f"pins/unserved{n}", f"Unserved pin {n}.", n, status=unserved[n % 3], pinned=True
            )
            for n in range(5)
        ),
        *(
            _stored(f"notes/unserved{n}", f"Unserved note {n}.", 10 + n, status=unserved[n % 3])
            for n in range(10)
        ),
        _stored("pins/standing", "Run make format before committing.", 3600, pinned=True),
        _stored("notes/live", "The server listens on 7777.", 7200),
    )

    assert "Unserved" not in memories
    assert "Run make format before committing." in memories
    assert "The server listens on 7777." in memories
    assert meta["source_count"] == 2


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_another_namespaces_pins_leave_out_what_the_home_listing_does(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Another namespace's pins are listed under the home recall's statement flags: a lapsed
    pin, the shell an expiry left and a pin on trial take none of their places."""
    from server.identity.app import namespace_guide
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import _read_other_namespace

    _listing_on(
        monkeypatch,
        tmp_path,
        _stored("pins/expired", "Lapsed pin.", 10, namespace="other", pinned=True, expired=True),
        _stored("pins/ended", "Ended pin.", 20, namespace="other", pinned=True, ended=True),
        _stored("pins/shell", "Shell.", 30, namespace="other", pinned=True, anonymized=True),
        _stored("pins/trial", "Trial.", 40, namespace="other", pinned=True, status="proposed"),
        _stored(
            "pins/standing", "Deploys go out on Tuesdays.", 3600, namespace="other", pinned=True
        ),
    )

    async def _guide(org: str, namespace: str) -> None:
        return None

    monkeypatch.setattr(namespace_guide, "current_guide", _guide)
    input = ContextPackInput(org="o", namespace="ns", agent="a", mode="startup", top_k=5)
    read = asyncio.run(_read_other_namespace(input, "other"))

    assert [p.memory_key for p in read.pins] == ["pins/standing"]


@pytest.mark.parametrize(
    ("user_id", "session_id", "read_scope", "read"),
    [
        ("-", "-", "namespace", ("*", "*")),
        ("u1", "-", "namespace", ("u1", "*")),
        ("u1", "s1", "namespace", ("u1", "*")),
        ("u1", "s1", "own_session", ("u1", "s1")),
    ],
)
def test_startup_recall_reads_the_identity_sentinel_as_unset(
    monkeypatch: pytest.MonkeyPatch,
    user_id: str,
    session_id: str,
    read_scope: str,
    read: tuple[str, str],
) -> None:
    """`Agent.call` stamps user_id / session_id "-"; like the pack's query path, the
    startup recall reads it as no filter, not as the rows written with no user. A named
    session is the one that reads: it bounds the listing only under own_session."""
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    seen: list[tuple[str, str]] = []

    async def _list(ident: Any, **kw: Any) -> list[Any]:
        seen.append((ident.user_id, ident.session_id))
        return []

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)

    _no_clickhouse(monkeypatch)
    asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                user_id=user_id,
                session_id=session_id,
                read_scope=read_scope,
                query="",
                mode="startup",
                top_k=5,
            )
        )
    )
    assert seen and set(seen) == {read}


def test_startup_recall_leaves_transcripts_out_before_its_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every session's tool-call transcripts would fill the k*2 newest rows once the
    session axis is open, so the recall leaves them (and the types an unfiltered search
    leaves out) out in the statement, not after it."""
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.domain.memory_types import excluded_from_unfiltered_search

    seen: list[dict[str, Any]] = []

    async def _list(ident: Any, **kw: Any) -> list[Any]:
        seen.append(kw)
        return []

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)

    _no_clickhouse(monkeypatch)
    across = list(excluded_from_unfiltered_search())
    for session_id, read_scope, excluded in (
        ("-", "namespace", across),
        ("s1", "namespace", across),
        ("s1", "own_session", []),
    ):
        seen.clear()
        asyncio.run(
            handle_context_pack(
                ContextPackInput(
                    org="o",
                    namespace="ns",
                    agent="a",
                    user_id="u1",
                    session_id=session_id,
                    read_scope=read_scope,
                    query="",
                    mode="startup",
                    top_k=5,
                )
            )
        )
        assert seen and all(kw["exclude_transcripts"] for kw in seen)
        assert all(list(kw["exclude_memory_types"]) == excluded for kw in seen)


def test_task_mode_without_query_recalls_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only startup is zero-query-friendly; other modes stay query-driven."""
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    called = {"list": 0}

    async def _list(*a: Any, **k: Any) -> list[Any]:
        called["list"] += 1
        return [_row("x", "should not be pulled")]

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)

    _no_clickhouse(monkeypatch)

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="",
                mode="task",
                top_k=5,
            )
        )
    )
    assert "memories" not in out.sections
    assert called["list"] == 0  # no recall fan-out for non-startup no-query


def _captured(key: str, value: str, age_s: int, tags: list[str], *, pinned: bool = False) -> str:
    """A coding capture's preference in `loom.memory`, its value as memory.set encodes it."""
    import json

    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
        "memory_type, value, tags, version, status, pinned, created_at) VALUES "
        f"('o', 'ns', 'a', '-', '-', '{key}', 'preference', '{json.dumps(value)}', {tags}, 1, "
        f"'active', {int(pinned)}, now() - INTERVAL {age_s} SECOND)"
    )


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_startup_listing_excludes_undecided(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An idea nobody decided answers a search, never the primer; a pinned one is decided
    and prints the option alone."""
    assistant = ["source:claude-code", "source_role:assistant"]
    hedge = " — floated by the assistant; the user said maybe later"
    memories, meta = _startup_memories(
        monkeypatch,
        tmp_path,
        _captured("idea", "Move CI caching to a Redis sidecar" + hedge, 10, assistant),
        _captured("pinned_idea", "Pin exact versions" + hedge, 20, assistant, pinned=True),
        _captured("rule", "Run pytest before each commit", 30, [*assistant, "source_role:user"]),
    )
    assert "Redis sidecar" not in memories
    assert "Pin exact versions" in memories and "floated by" not in memories
    assert "Run pytest before each commit" in memories
    assert meta["source_count"] == 2


def test_startup_slack_includes_out_of_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """A startup pack with a query asks its search for the hits it may drop as off the
    request's line and as undecided, and serves `top_k` of those left: here the search
    asked for 2 + 10 and two session rows of another session left."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import (
        OUT_OF_LINE_SLACK,
        STARTUP_UNDECIDED_SLACK,
        handle_context_pack,
    )

    _no_clickhouse(monkeypatch)

    def hit(key: str, tags: tuple[str, ...], session: str) -> SimpleNamespace:
        return SimpleNamespace(
            namespace="ns",
            memory_key=key,
            content_excerpt=f"text of {key}",
            source="fact",
            source_resource_id="",
            rank_score=0.9,
            temporal_anchor="",
            valid_at="",
            memory_type="semantic",
            stage="decided",
            _row_tags=tags,
            _row_identity=("a", "-", session),
        )

    asked: list[int] = []

    async def _search(inp: Any, *a: Any, **k: Any) -> Any:
        asked.append(inp.top_k)
        results = [
            hit("other1", ("scope:session",), "s-other"),
            hit("other2", ("scope:session",), "s-other"),
            hit("rule1", (), "-"),
            hit("rule2", (), "-"),
            hit("rule3", (), "-"),
        ]
        return MemorySearchOutput.model_construct(
            results=results,
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", mode="startup", top_k=2)
        )
    )
    # the memories section's search (the decisions section makes its own)
    assert asked[0] == 2 + OUT_OF_LINE_SLACK + STARTUP_UNDECIDED_SLACK
    memories = out.sections["memories"]
    assert "other" not in memories
    assert "text of rule1" in memories and "text of rule2" in memories
    assert "text of rule3" not in memories
