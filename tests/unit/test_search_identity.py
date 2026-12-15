"""memory.search over the namespace's identity: which names are asked and which are the
query's own, that a name a person hides boosts, seeds and counts nothing, and that a
hit's `entity_via` comes from the row the hit serves, within the read scope."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app import identity as identity_app
from server.memory.app.search import computed, context, output, scope, side_legs
from tests.unit.ch_fake import RecordingCH, identity_has_time
from tests.unit.test_identity import _ch, _decision


@pytest.fixture(autouse=True)
def _has_time(monkeypatch: pytest.MonkeyPatch) -> None:
    identity_has_time(monkeypatch)


async def _scope(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH, request: MemorySearchInput, parsed: list[str]
) -> scope._SearchRun:
    """The names `request` searches for, resolved as phase 11 resolves them, with
    `parsed` the entities the intent parser found."""
    monkeypatch.setattr(identity_app, "get_client", lambda: ch)
    monkeypatch.setattr(scope, "_enrichment_parser_gate_active", lambda _input: False)

    async def settled(_input: object, _run: object, _work: object) -> None:
        return None

    monkeypatch.setattr(scope, "_settle_namespaces", settled)
    calibration = asyncio.create_task(asyncio.sleep(0))
    await calibration
    run = scope._SearchRun("", None, calibration, None)
    run.namespaces = ["n"]
    await scope._resolve_entity_scope(request, run, parsed, {})
    return run


async def test_the_parsers_entities_are_extracted_and_listed_only_when_hidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R1.11a: without an `entity_filter`, the query's entities are the server's own; the
    hidden one is listed, the widened one only matched. Fails when the parser's names
    are passed as asked."""
    ch = _ch({"tom": "thomas"}, made=[_decision("not_entity", "misc")])
    request = MemorySearchInput(org="o", namespace="n", query="what did tom say about misc")
    run = await _scope(monkeypatch, ch, request, ["Tom", "misc"])
    identity = run.identity_by_ns["n"]
    assert identity.asked == () and identity.extracted == ("tom", "misc")
    [entry] = identity.block()
    assert entry.asked == "misc" and entry.hidden
    assert run.effective_entity_filter == ["tom"]

    asked = MemorySearchInput(org="o", namespace="n", query="q", entity_filter=["Tom"])
    run = await _scope(monkeypatch, ch, asked, ["misc"])
    assert run.identity_by_ns["n"].asked == ("tom",)
    assert run.identity_by_ns["n"].extracted == ()


async def test_a_hidden_filter_name_boosts_and_seeds_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R1.11: a hidden `entity_filter` name is not embedded for the entity boost and does
    not seed the entity-summary leg; a visible one still does. Fails when the hidden
    name reaches either."""
    ch = _ch(made=[_decision("not_entity", "misc")])
    request = MemorySearchInput(org="o", namespace="n", query="q", entity_filter=["misc", "acme"])
    run = await _scope(monkeypatch, ch, request, [])
    assert run.effective_entity_filter == ["acme"]
    assert run.entity_filter_by_ns["n"] == ["acme"]

    embedded: list[list[str]] = []

    async def boosts(*, query_entities: list[str], **_kw: Any) -> dict:
        embedded.append(list(query_entities))
        return {}

    monkeypatch.setattr(side_legs, "_ann_entity_boosts", boosts)
    ctx = SimpleNamespace(
        input=request,
        actual_work={"embedding_calls": 0},
        embedder=None,
        namespaces=["n"],
        effective_entity_filter=run.effective_entity_filter,
        identity_by_ns=run.identity_by_ns,
    )
    task = side_legs._launch_entity_boost(ctx)  # type: ignore[arg-type]
    assert task is not None
    await task
    assert embedded == [["acme"]]
    assert side_legs._seed_entity_summary_entities("q", run.effective_entity_filter) == ["acme"]

    only_hidden = MemorySearchInput(org="o", namespace="n", query="q", entity_filter=["misc"])
    run = await _scope(monkeypatch, ch, only_hidden, [])
    assert run.effective_entity_filter == []
    ctx.effective_entity_filter = run.effective_entity_filter
    assert side_legs._launch_entity_boost(ctx) is None  # type: ignore[arg-type]


async def test_a_hidden_handle_seeds_no_entity_summary(monkeypatch: pytest.MonkeyPatch) -> None:
    """R1.11: on the cheap path no name is asked, so no gather ran; a query handle a person
    hides (`@todo`) still seeds no entity summary, and a visible one does. Fails when a
    seed the gather did not reach skips the hidden check."""
    from server.memory.app import retrieval

    seeded: list[list[str]] = []

    async def present(*_a: Any, **_kw: Any) -> frozenset[str]:
        return frozenset()

    async def summaries(*_a: Any, entity_filter: list[str], **_kw: Any) -> list[Any]:
        seeded.append(list(entity_filter))
        return []

    monkeypatch.setattr(retrieval, "summary_entities_present", present)
    monkeypatch.setattr(retrieval, "fetch_entity_summaries", summaries)
    monkeypatch.setattr(side_legs, "get_client", lambda: None)
    ch = _ch(made=[_decision("not_entity", "todo")])
    monkeypatch.setattr(identity_app, "get_client", lambda: ch)
    ctx = SimpleNamespace(
        input=MemorySearchInput(org="o", namespace="n", query="what about @todo and @jdoe"),
        embedder=SimpleNamespace(model_name="m"),
        namespaces=["n"],
        effective_entity_filter=[],
        entity_filter_by_ns={},
        identity_by_ns={},
        query_vec=[0.0],
    )
    task = await side_legs._launch_entity_summary_leg(ctx)  # type: ignore[arg-type]
    assert task is not None
    await task
    assert seeded == [["jdoe"]]


async def test_a_hidden_recent_seed_seeds_no_graph_expansion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R1.11: a recent graph seed a person hides seeds no neighbour read, with no asked
    name and so no gather. Fails when only the neighbours the read returns are checked."""
    from server.memory.app import retrieval
    from server.memory.app.search import graph

    seeded: list[list[str]] = []

    async def recent(*_a: Any) -> list[str]:
        return ["todo", "acme"]

    async def neighbors(*_a: Any, seed_entities: list[str], **_kw: Any) -> list[str]:
        seeded.append(list(seed_entities))
        return ["beta"]

    monkeypatch.setattr(graph, "_recent_graph_seeds", recent)
    monkeypatch.setattr(retrieval, "fetch_graph_neighbors", neighbors)
    monkeypatch.setattr(graph, "get_client", lambda: _ch(made=[_decision("not_entity", "todo")]))
    ctx = SimpleNamespace(
        input=MemorySearchInput(org="o", namespace="n", query="q", search_mode="graph"),
        actual_work={},
        effective_entity_filter=[],
        entity_filter_by_ns={},
        identity_by_ns={},
        namespaces=["n"],
        query_anchor_iso=None,
        obs_date=None,
        graph_paths_by_ns={},
        graph_expanded_by_ns={},
    )
    await graph._run_graph_expansion(ctx)  # type: ignore[arg-type]
    assert seeded == [["acme"]]
    assert ctx.graph_expanded_by_ns == {"n": ["beta"]}


async def test_a_name_one_namespace_hides_boosts_only_the_others_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R1.10: `todo` is hidden in the personal namespace and not in the team's. The ANN
    entity boost still embeds it, for the team namespace's rows only. Fails when the
    personal rows that name `todo` are boosted."""

    class ByNamespace(RecordingCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
            hides = (params or {}).get("ns") == "me"
            ch = _ch(made=[_decision("not_entity", "todo")] if hides else [])
            return await ch.query_all(sql, params, **kw)

    found, _ = await identity_app.search_names(
        "o", ["me", "team"], [], extracted=["todo"], op="t", ch=ByNamespace()
    )
    assert identity_app.visible_names(found) == ["todo"]
    scoped: list[Any] = []

    async def boosts(*, namespaces_of: dict[str, list[str]], **_kw: Any) -> dict:
        scoped.append(namespaces_of)
        return {}

    monkeypatch.setattr(side_legs, "_ann_entity_boosts", boosts)
    ctx = SimpleNamespace(
        input=MemorySearchInput(org="o", namespace="me", query="what is on my todo list"),
        actual_work={"embedding_calls": 0},
        embedder=None,
        namespaces=["me", "team"],
        effective_entity_filter=identity_app.visible_names(found),
        identity_by_ns=found,
    )
    task = side_legs._launch_entity_boost(ctx)  # type: ignore[arg-type]
    assert task is not None
    await task
    assert scoped == [{"todo": ["team"]}]


async def test_an_asked_name_counts_once_in_the_entity_boost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An asked name's cluster and its other spellings are one group of the boost: `tom`
    with `thomas` (joined), and `repos` with the held spelling `repo`, which the map
    does not join. Fails when `repo` and `repos` each earn a share."""
    ch = _ch({"tom": "thomas"}, held=["repo"])
    monkeypatch.setattr(identity_app, "get_client", lambda: ch)
    found, by_ns = await identity_app.search_names("o", ["n"], ["Tom", "repos"], op="t", ch=ch)
    ctx = SimpleNamespace(
        identity_by_ns=found, entity_filter_by_ns=by_ns, effective_entity_filter=["tom", "repos"]
    )
    groups = context.entity_groups_for(ctx, "n")  # type: ignore[arg-type]
    assert sorted(map(sorted, groups)) == [["repo", "repos"], ["thomas", "tom"]]
    assert context.entity_groups_for(ctx, "other") == [["tom"], ["repos"]]  # type: ignore[arg-type]


async def test_a_hidden_aggregate_term_counts_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The derived aggregate counts nothing under a term a person hides, and counts a
    term with no name as written. Fails when a hidden term falls back to equality."""
    ch = _ch({"tom": "thomas"}, made=[_decision("not_entity", "misc")])
    monkeypatch.setattr(identity_app, "get_client", lambda: ch)
    request = SimpleNamespace(org="o", namespace="n")
    misc, tom, nothing = await computed._canonical_terms(request, ["misc", "tom", "!!!"])
    assert misc == []
    assert set(tom or []) >= {"tom", "thomas"}
    assert nothing is None
    first = ch.statements("SELECT mention_text, canonical_text")[0]
    assert {"misc", "tom"} <= set(first.params["names"]), "one gather for the terms"


async def test_entity_via_reads_the_hits_own_row_within_the_read_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two users wrote key `k`. Under a token narrowed to u1, the point read binds u1 and
    `entity_via` names what u1's row holds; the identity entry lists only that. Fails
    when another user's row at the key supplies the entities."""
    found, bound = await identity_app.search_names(
        "o", ["n"], ["tom"], op="t", ch=_ch({"tom": "thomas", "tommy": "thomas"})
    )
    rows = {
        "u1": {"namespace": "n", "agent": "a", "user_id": "u1", "session_id": "-"},
        "u2": {"namespace": "n", "agent": "a", "user_id": "u2", "session_id": "-"},
    }
    held = {"u1": ["tommy"], "u2": ["thomas"]}

    def point_read(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        users = [params["scope_uid"]] if "scope_uid" in params else list(rows)
        return [{**rows[u], "memory_key": "k", "entities": held[u]} for u in users]

    ch = RecordingCH(strict=False).on("FROM loom.memory_embeddings FINAL", point_read)
    one_user = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    monkeypatch.setattr(output, "get_client", lambda: ch)
    monkeypatch.setattr(output, "request_scope", lambda: one_user)
    ctx = SimpleNamespace(
        input=SimpleNamespace(org="o", namespace="n"),
        effective_entity_filter=["tom"],
        entity_filter_by_ns=bound,
        identity_by_ns=found,
    )

    def hit(*, writer: tuple[str, str, str] | None) -> _MemorySearchHit:
        h = _MemorySearchHit(
            memory_key="k", memory_type="semantic", content_excerpt="", distance=0.1, similarity=0.9
        )
        h._row_identity = writer
        return h

    named, unnamed = hit(writer=("a", "u1", "-")), hit(writer=None)
    await output._fill_entity_via(ctx, [named, unnamed])  # type: ignore[arg-type]
    [statement] = ch.statements("FROM loom.memory_embeddings FINAL")
    assert "user_id = {scope_uid:String}" in statement.sql
    assert named.entity_via == "tommy"
    assert unnamed.entity_via == "tommy", "the key's one row in scope"
    [entry] = output._identity_block(ctx, [named, unnamed])  # type: ignore[arg-type]
    assert entry.members_used == ["tom", "tommy"] and entry.display_name == "tom"


async def test_a_search_entry_lists_the_names_its_legs_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Asked `Tomas`, the spelling `toma` has no map row, no co-occurrence, and a
    searchable row that names it, as a row the entity extractor filled: the legs bind it
    and the entry lists it. Asked `thomas`, no row names `thoma`: neither binds nor
    lists it. Fails when a search entry leaves out a name its legs bound, or lists one
    they did not."""
    ch = _ch({"tommy": "tomas", "tom": "thomas"}, held=["toma"])
    request = MemorySearchInput(
        org="o", namespace="n", query="q", entity_filter=["Tomas", "thomas"]
    )
    run = await _scope(monkeypatch, ch, request, [])
    monkeypatch.setattr(output, "request_scope", lambda: WHOLE_NAMESPACE)
    ctx = SimpleNamespace(
        input=SimpleNamespace(org="o", namespace="n"),
        effective_entity_filter=run.effective_entity_filter,
        entity_filter_by_ns=run.entity_filter_by_ns,
        identity_by_ns=run.identity_by_ns,
    )
    tomas, thomas = output._identity_block(ctx, [])  # type: ignore[arg-type]
    assert sorted(tomas.members_used) == ["toma", "tomas", "tommy"]
    assert tomas.members_total == 3
    assert sorted(thomas.members_used) == ["thomas", "tom"]
    assert thomas.members_total == 2
