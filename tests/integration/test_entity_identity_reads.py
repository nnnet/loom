"""The identity store's reads on a live ClickHouse: the members of a canonical through the
map's `by_canonical` projection, each confirmed by its own newest row, in one statement
or in pages, and the decisions naming a set of names. Skips without LOOM_CH_HOST."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.ch import get_client
from server.memory.store import entity_identity as identity
from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


async def _map(ch: Any, org: str, *pairs: tuple[str, str], gone: bool = False) -> None:
    at = datetime.now(UTC) if gone else None
    rows = [
        {"org": org, "namespace": "ns", "mention_text": m, "canonical_text": c, "tombstoned_at": at}
        for m, c in pairs
    ]
    await identity.insert_map_rows(ch, rows)


async def test_members_of_and_their_pages(ch: Any) -> None:
    org = unique_org("eident")
    await _map(ch, org, ("h", "h"), ("m1", "h"), ("m2", "h"), ("m3", "h"), ("m4", "h"))
    await _map(ch, org, ("g", "g"), ("n1", "g"))
    # m2 moved to g since, and m4's newest row is tombstoned: neither is h's now
    await _map(ch, org, ("m2", "g"))
    await _map(ch, org, ("m4", "h"), gone=True)
    p = {"org": org, "namespace": "ns"}
    members, capped = await identity.members_of(ch, **p, heads=["h", "g", "none"])
    assert members == {"h": ["m1", "m3"], "g": ["m2", "n1"]} and capped == set()
    # by_canonical still lists m2 and m4 under h: a page can hold fewer members than its
    # limit and still not be the last
    pages, after = [], ""
    while True:
        page, after = await identity.members_page(ch, **p, head="h", after=after, limit=2)
        pages.append(page)
        if not after:
            break
    assert pages == [["m1"], ["m3"], []]


async def test_members_of_marks_capped_heads(ch: Any) -> None:
    """`big` has `MEMBERS_CAP` members; `INNER_CAP` mentions once pointed at `wide`, and
    all but three point elsewhere since, so only its inner count caps it; `small` beside
    them is not capped."""
    org = unique_org("eident")
    big = [(f"b{i:04d}", "big") for i in range(identity.MEMBERS_CAP)]
    await _map(ch, org, *big, ("s1", "small"))
    wide = [f"w{i:04d}" for i in range(identity.INNER_CAP)]
    await _map(ch, org, *((m, "wide") for m in wide))
    await _map(ch, org, *((m, "elsewhere") for m in wide[3:]))
    p = {"org": org, "namespace": "ns"}
    members, capped = await identity.members_of(ch, **p, heads=["big", "small", "wide"])
    assert capped == {"big", "wide"}
    assert members["big"] == [m for m, _ in big] and members["small"] == ["s1"]
    assert members["wide"] == wide[:3]


async def test_decisions_naming(ch: Any) -> None:
    org = unique_org("eident")
    now = datetime.now(UTC)
    same, revoked = str(uuid.uuid4()), str(uuid.uuid4())
    common: dict[str, Any] = {"org": org, "namespace": "ns", "source_class": "direct"}
    rows = [
        *identity.decision_rows(
            **common,
            decision_id=same,
            kind="same",
            entity="a",
            other="b",
            actor="Human:Ana",
            decided_at=now,
            version=1,
        ),
        *identity.decision_rows(
            **common,
            decision_id=revoked,
            kind="different",
            entity="a",
            other="c",
            actor="human:bo",
            decided_at=now,
            version=1,
        ),
        *identity.decision_rows(
            **common,
            decision_id=revoked,
            kind="different",
            entity="a",
            other="c",
            actor="human:bo",
            decided_at=now,
            version=2,
            revoked_at=now,
            revoked_by="human:ana",
        ),
        *identity.decision_rows(
            **common,
            decision_id=str(uuid.uuid4()),
            kind="pass_summary",
            entity="",
            actor="",
            decided_at=now,
            version=1,
            reason='{"keyed": 3}',
        ),
    ]
    await identity.insert_decision_rows(ch, rows)
    p = {"org": org, "namespace": "ns"}
    in_force = await identity.decisions_naming(ch, **p, names=["b", "c"])
    assert [(d.decision_id, d.actor) for d in in_force] == [(same, "human:ana")]
    every = await identity.decisions_naming(ch, **p, names=["a"], include_revoked=True, detail=True)
    assert {(d.decision_id, d.version, d.revoked_by) for d in every} == {
        (same, 1, ""),
        (revoked, 2, "human:ana"),
    }
    assert [d.decision_id for d in await identity.namespace_decisions(ch, **p)] == [same]
    summary = await identity.pass_summary(ch, **p)
    assert summary is not None and summary.reason == '{"keyed": 3}'


# ---------------------------------------------------------------------------
# The name-matching reads answer for a name's cluster (`server.memory.app.identity`)
# ---------------------------------------------------------------------------

# Above any version a write stamps now: a join or a decision this test makes is the newest
# row of its name whatever the write path maps later.
_LATEST = 2**62


async def _join(ch: Any, org: str, ns: str, *pairs: tuple[str, str]) -> None:
    rows = [
        {
            "org": org,
            "namespace": ns,
            "mention_text": m,
            "canonical_text": c,
            "strategy": "exact",
            "version": _LATEST,
        }
        for m, c in pairs
    ]
    await identity.insert_map_rows(ch, rows)


async def _decide(ch: Any, org: str, ns: str, kind: str, entity: str, other: str = "") -> None:
    await identity.insert_decision_rows(
        ch,
        identity.decision_rows(
            org=org,
            namespace=ns,
            decision_id=str(uuid.uuid4()),
            kind=kind,
            entity=entity,
            other=other,
            keep="entity" if other else "",
            actor="human:ana",
            source_class="direct",
            decided_at=datetime.now(UTC),
            version=1,
        ),
    )


async def _write(agent: Any, *rows: tuple[str, list[str], list[tuple[str, str, str]]]) -> None:
    await agent.memory.bulk_set(
        [
            {
                "memory_key": key,
                "value": f"{key}: " + "; ".join(" ".join(t) for t in triples),
                "memory_type": "semantic",
                "entities": entities,
                "relations": triples,
            }
            for key, entities, triples in rows
        ]
    )

    async def projected() -> bool:
        listed = await agent.call("facts.list", limit=50)
        return len(listed["rows"]) >= sum(len(t) for _, _, t in rows)

    await eventually(projected, description="the triples projected")


async def test_one_entity_on_every_read(agent: Any, ch: Any) -> None:
    """`tom` is joined to `thomas` in the map: every name-matching read answers for both
    names, and says so in its `identity` list. Fails when a read matches the asked name
    alone."""
    await _write(
        agent,
        ("employment", ["thomas", "acme"], [("thomas", "works_at", "acme")]),
        ("home", ["tom", "nyc"], [("tom", "lives_in", "nyc")]),
    )
    org, ns = "test-org", agent.namespace
    await _join(ch, org, ns, ("tom", "thomas"))

    listed = await agent.call("facts.list", entity="Tom")
    assert {r["subject"] for r in listed["rows"]} == {"tom", "thomas"}
    [entry] = listed["identity"]
    assert entry["asked"] == "tom" and entry["display_name"] == "thomas"
    assert set(entry["members_used"]) >= {"tom", "thomas"} and not entry["hidden"]

    related = await agent.call("facts.related", entity="tom")
    assert {r["entity"] for r in related["related"]} >= {"acme", "nyc"}

    walk = await agent.call("facts.traverse", seed_entity="tom", max_hops=1)
    assert {n["entity"] for n in walk["nodes"]} >= {"acme", "nyc"}

    path = await agent.call("facts.path", entity_a="tom", entity_b="Thomas")
    assert path["found"] and path["hops"] == 0
    # no edge joins tom and thomas: a path crosses their cluster as one node
    across = await agent.call("facts.path", entity_a="acme", entity_b="nyc")
    assert across["found"] and across["hops"] == 2
    assert across["path"] == ["acme", "thomas", "nyc"]

    timeline = await agent.call("memory.timeline", entity="tom")
    assert {e["memory_key"] for e in timeline["events"]} == {"employment", "home"}
    assert timeline["identity"][0]["display_name"] == "thomas"

    near = await agent.call("memory.related", memory_key="home")
    assert [r["memory_key"] for r in near["results"]] == ["employment"]
    assert near["results"][0]["shared_entities"] == ["thomas"]

    found = await agent.call("memory.search", query="where does tom work", entity_filter=["tom"])
    assert found["identity"][0]["asked"] == "tom"
    via = {h["memory_key"]: h.get("entity_via") for h in found["results"]}
    assert via.get("employment") == "thomas" and via.get("home") is None


async def test_a_hidden_name_is_left_out_on_the_far_side(agent: Any, ch: Any) -> None:
    """A person marks `acme` not an entity: facts by `alice` leave out the relation to it,
    her neighbours leave it out, and asking for it answers nothing with `hidden: true`.
    The memory row that names it is still served by its text."""
    await _write(
        agent,
        ("job", ["alice", "acme"], [("alice", "works_at", "acme")]),
        ("city", ["alice", "berlin"], [("alice", "lives_in", "berlin")]),
    )
    org, ns = "test-org", agent.namespace
    await _decide(ch, org, ns, "not_entity", "acme")

    listed = await agent.call("facts.list", entity="alice")
    assert {r["object"] for r in listed["rows"]} == {"berlin"}
    assert "identity" not in listed
    related = await agent.call("facts.related", entity="alice")
    assert {r["entity"] for r in related["related"]} == {"berlin"}
    asked = await agent.call("facts.list", entity="acme")
    assert asked["rows"] == [] and asked["identity"][0]["hidden"] is True
    timeline = await agent.call("memory.timeline", entity="acme")
    assert timeline["events"] == [] and timeline["identity"][0]["hidden"] is True
    assert (await agent.memory.get("job")) is not None


async def test_a_hidden_name_the_query_names_is_one_line_of_each_text_surface(
    agent: Any, ch: Any
) -> None:
    """A person marks `todo` not an entity: a search whose query names it lists it hidden,
    and the `loom_search` text and the `context.pack` memories section print one line for
    it; `tom`, joined to `thomas`, prints nothing. Fails when a text surface leaves the
    hidden name unexplained or prints a line for another entry."""
    from server.transport.mcp_tools import search_answer

    await _write(
        agent,
        ("chores", ["todo", "release"], [("todo", "blocks", "release")]),
        ("home", ["tom", "nyc"], [("tom", "lives_in", "nyc")]),
    )
    org, ns = "test-org", agent.namespace
    await _join(ch, org, ns, ("tom", "thomas"))
    await _decide(ch, org, ns, "not_entity", "todo")
    # the query parser reads a "latest" question, and its quoted names are its entities
    query = 'what is the latest on "todo" and "tom"'
    line = "('todo' is marked not an entity in this namespace)"

    found = await agent.call("search.query", query=query, namespace_scope="this")
    [entry] = found["memory"]["identity"]
    assert entry["asked"] == "todo" and entry["hidden"] is True
    text = search_answer(found, {"query": query}, ns, "")["content"][0]["text"]
    assert line in text.splitlines()
    assert text.count("marked not an entity") == 1

    pack = await agent.call("context.pack", query=query)
    assert pack["sections"]["memories"].splitlines()[0] == line
    assert pack["rendered"].count("marked not an entity") == 1


async def test_a_join_the_identifier_gate_refuses_reads_separate(agent: Any, ch: Any) -> None:
    """A map row between two identifiers that name different things joins nothing."""
    await _write(
        agent,
        ("one", ["file-1", "build"], [("file-1", "breaks", "build")]),
        ("two", ["file-2", "deploy"], [("file-2", "breaks", "deploy")]),
    )
    await _join(ch, "test-org", agent.namespace, ("file-1", "file-2"))
    listed = await agent.call("facts.list", entity="file-1")
    assert {r["subject"] for r in listed["rows"]} == {"file-1"}
    assert "identity" not in listed


async def test_a_single_valued_relation_keeps_one_current_value_across_a_join(
    agent: Any, ch: Any
) -> None:
    """`lives_in` is single-valued: under two joined names, the value seen last is current
    and the other is served with `current: false` and the join named."""
    await _write(agent, ("before", ["bob", "paris"], [("bob", "lives_in", "paris")]))
    await _write(agent, ("after", ["robert", "rome"], [("robert", "lives_in", "rome")]))
    await _join(ch, "test-org", agent.namespace, ("bob", "robert"))
    listed = await agent.call("facts.list", subject="robert", relation="lives_in")
    by_object = {r["object"]: r for r in listed["rows"]}
    assert by_object["rome"]["current"] is True
    assert by_object["paris"]["current"] is False
    assert by_object["paris"]["not_current_reason"] == "identity: bob is the same entity as robert"


async def test_each_namespace_binds_its_own_names(ch: Any) -> None:
    """I10: a join in one namespace widens a search's names there and nowhere else; a
    spelling only a row holds joins, one no row holds does not."""
    from server.memory.app import identity as identity_app
    from server.memory.store.rows import build_embedding_row

    org = unique_org("eident")
    await _join(ch, org, "a", ("tom", "thomas"))
    row = build_embedding_row(org=org, namespace="b", agent="a", memory_key="k", entities=["toma"])
    await ch.insert("loom.memory_embeddings", [row])
    found, by_ns = await identity_app.search_names(
        org, ["a", "b"], ["Tom", "Tomas"], op="memory.search", ch=ch
    )
    assert "thomas" in by_ns["a"] and "thomas" not in by_ns["b"]
    assert "toma" in by_ns["b"], "a row of the searched namespaces holds it"
    assert found["a"].widened("Tom") and not found["b"].widened("Tom")


async def test_every_aggregate_counts_a_cluster_once(agent: Any, ch: Any) -> None:
    """`tom` joined to `thomas` is one entity of the taxonomy, the summary, the outline and
    the export, and `misc` marked not an entity is in none of them. The taxonomy kept
    before the join and the decision is not served after either. Fails when a reader
    counts stored names or the memo key misses the map or the decisions."""
    from server.memory.app.entity_export import export_entity_graph

    await _write(
        agent,
        ("employment", ["thomas", "acme"], []),
        ("home", ["tom", "nyc"], []),
        ("chore", ["misc", "acme"], []),
    )
    org, ns = "test-org", agent.namespace

    async def counted() -> dict[str, int]:
        taxonomy = await agent.call("namespace.taxonomy")
        return {e["value"]: e["count"] for e in taxonomy["entities"]}

    async def stored() -> bool:
        return (await counted()).get("tom") == 1

    await eventually(stored, description="the taxonomy kept with stored names")
    await _join(ch, org, ns, ("tom", "thomas"))
    await _decide(ch, org, ns, "not_entity", "misc")
    assert await counted() == {"thomas": 2, "acme": 2, "nyc": 1}

    async def hubs() -> dict[str, int]:
        outline = await agent.call("memory.outline")
        return {h["entity"]: h["degree"] for h in outline["hubs"]}

    async def outlined() -> bool:
        return "thomas" in await hubs()

    await eventually(outlined, description="the entity edges projected")
    assert set(await hubs()) == {"thomas", "acme", "nyc"}
    assert (await hubs())["thomas"] == 2
    summary = await agent.call("namespace.summary")
    assert {e["entity"] for e in summary["top_entities"]} == {"thomas", "acme", "nyc"}

    doc = json.loads(await export_entity_graph(ch, org=org, namespace=ns, fmt="jsonld"))
    nodes = {i["label"]: i for i in doc["@graph"] if i["@type"] == "loom:Entity"}
    assert set(nodes) == {"thomas", "acme", "nyc"}
    assert [a["label"] for a in nodes["thomas"]["owl:sameAs"]] == ["tom"]
    assert [d["entity"] for d in doc["loom:decisions"]] == ["misc"]


async def test_a_new_spelling_joins_and_every_row_keeps_its_name_as_written(
    agent: Any, ch: Any
) -> None:
    """`billing_service`, set first, maps to itself; `billing service`, bulk-set after,
    joins it, and both are filed under their blocking keys. Each row's edges keep the name
    it was written with, and a read of either spelling answers for both. Fails when a write
    stores the canonical name or a name the map holds is mapped again."""
    org, ns = "test-org", agent.namespace
    scope = {"org": org, "ns": ns}
    await agent.memory.set(
        "one", "billing_service bills acme", entities=["billing_service", "acme"]
    )
    await _write(agent, ("two", ["billing service", "ledger"], []))
    await _write(agent, ("three", ["billing_service", "ledger"], []))

    async def mapped() -> dict[str, str]:
        rows = await ch.query_all(
            "SELECT mention_text, canonical_text FROM loom.entity_canonical_map FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "SETTINGS select_sequential_consistency = 1",
            params=scope,
        )
        return {r["mention_text"]: r["canonical_text"] for r in rows}

    joined = await eventually(
        lambda: _holds(mapped, "billing service"), description="the new spelling mapped"
    )
    assert joined["billing service"] == "billing_service"
    assert joined["billing_service"] == "billing_service"
    keyed = await ch.query_all(
        "SELECT DISTINCT name FROM loom.entity_name_keys "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "SETTINGS select_sequential_consistency = 1",
        params=scope,
    )
    assert {r["name"] for r in keyed} >= {"billing_service", "billing service", "ledger"}
    edges = await ch.query_all(
        "SELECT DISTINCT arrayJoin([entity_a, entity_b]) AS name FROM loom.entity_edges "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "SETTINGS select_sequential_consistency = 1",
        params=scope,
    )
    assert {r["name"] for r in edges} == {
        "billing_service",
        "billing service",
        "acme",
        "ledger",
    }
    timeline = await agent.call("memory.timeline", entity="billing service")
    assert {e["memory_key"] for e in timeline["events"]} == {"one", "two", "three"}


async def _holds(read: Any, name: str) -> dict[str, str] | None:
    got: dict[str, str] = await read()
    return got if name in got else None
