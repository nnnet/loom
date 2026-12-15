"""`entity.decide` and `entity.history` against a live server and ClickHouse: a dry run
writes nothing, a commit lands its decision for the next read, a repeat and a repeated
revoke write nothing, a decision in force refuses its opposite, and the history pages
its lists by name, by prefix and namespace-wide. The store's listing reads are checked
on the live ClickHouse too. Skips without LOOM_CH_HOST."""

from __future__ import annotations

import math
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth.jwt import mint_token
from server.core.ch import get_client, query_tag
from server.memory.store import entity_identity as identity
from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

# Above any version a write stamps now, as in test_entity_identity_reads.
_LATEST = 2**62


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def admin(control_plane_url: str) -> AsyncIterator[Any]:
    """An Agent in a unique namespace of `test-org` with the admin role the op needs."""
    from loom import Agent

    ns = f"test-{os.urandom(4).hex()}"
    token = mint_token(
        subject="entity-admin",
        org="test-org",
        namespaces=[ns],
        roles=["admin"],
        ttl_seconds=3600,
    )
    async with Agent(
        org="test-org", namespace=ns, agent="test-agent", base_url=control_plane_url, api_key=token
    ) as a:
        yield a


async def _map(
    ch: Any, org: str, ns: str, *pairs: tuple[str, str], confidence: float = 1.0
) -> None:
    """Map rows, with the blocking keys a name a write stores is filed under."""
    await identity.insert_keys(ch, identity.key_rows(org, ns, [m for m, _ in pairs]))
    rows = [
        {
            "org": org,
            "namespace": ns,
            "mention_text": m,
            "canonical_text": c,
            "strategy": "variant" if m != c else "self",
            "confidence": confidence,
            "version": _LATEST,
        }
        for m, c in pairs
    ]
    await identity.insert_map_rows(ch, rows)


async def _decide(admin: Any, **fields: Any) -> dict[str, Any]:
    return await admin.call("entity.decide", **fields)


async def test_a_same_previews_lands_repeats_and_revokes(admin: Any, ch: Any) -> None:
    ns = admin.namespace
    await _map(
        ch, "test-org", ns, ("billing-svc", "billing-svc"), ("payments-ledger", "payments-ledger")
    )
    pair = {"decision": "same", "entity": "billing-svc", "other": "payments-ledger"}

    preview = await _decide(admin, **pair)
    assert preview["dry_run"] and not preview["applied"] and preview["decision_id"] is None
    assert preview["known"] == {"billing-svc": True, "payments-ledger": True}
    assert preview["next"] == "nothing written; send dry_run: false to record it"
    assert {m["name"] for m in preview["cluster_after"]["members"]} == {
        "billing-svc",
        "payments-ledger",
    }
    assert preview["cluster_after"]["display_name"] == "payments-ledger"
    assert preview["preview_incomplete"] == [] and preview["facts_by_name"] is not None

    with pytest.raises(Exception, match="reason"):
        await _decide(admin, **pair, dry_run=False)
    made = await _decide(admin, **pair, reason="the service was renamed", dry_run=False)
    assert made["applied"] and made["decision"]["decision"] == "same"
    decided = made["decision_id"]

    # the next read, on any replica, reads the decision
    history = await admin.call("entity.history", entity="billing-svc", decided_by="person")
    assert [d["decision_id"] for d in history["decisions"]] == [decided]
    assert history["entity"]["display_name"] == "payments-ledger"
    assert history["automatic_joins"] is None and history["upgrade_separated"] is None

    again = await _decide(admin, **pair, reason="again", dry_run=False)
    assert not again["applied"] and again["decision_id"] == decided
    assert again["next"] == f"already in force as {decided}; nothing to record"
    # the same decision with its names the other way round, keeping the same name
    swapped = await _decide(
        admin, decision="same", entity="payments-ledger", other="billing-svc", keep="entity"
    )
    assert swapped["decision_id"] == decided and not swapped["applied"]

    # a different across the same is refused, naming the decision to revoke
    with pytest.raises(Exception, match=decided):
        await _decide(admin, decision="different", entity="billing-svc", other="payments-ledger")

    revoked = await _decide(
        admin, decision="revoke", decision_id=decided, reason="wrong", dry_run=False
    )
    assert revoked["applied"] and revoked["decision"]["revoked_at"] is not None
    by_names = await _decide(
        admin,
        decision="revoke",
        entity="billing-svc",
        other="payments-ledger",
        reason="wrong",
        dry_run=False,
    )
    assert not by_names["applied"] and by_names["decision_id"] == decided
    # made again, it is the next decision
    remade = await _decide(admin, **pair, reason="renamed after all", dry_run=False)
    assert remade["applied"] and remade["decision_id"] != decided


async def test_refusals_say_what_to_send(admin: Any, ch: Any) -> None:
    ns = admin.namespace
    await _map(ch, "test-org", ns, ("issue-123", "issue-123"), ("issue-124", "issue-124"))
    with pytest.raises(Exception, match="allow_unknown"):
        await _decide(admin, decision="same", entity="issue-123", other="never-written")
    unknown = await _decide(
        admin, decision="same", entity="issue-123", other="never-written", allow_unknown=True
    )
    assert unknown["known"]["never-written"] is False and "unknown_name" in unknown["warnings"]
    # two names the identifier gate refuses: a warning on the dry run, refused to commit
    mismatch = await _decide(admin, decision="same", entity="issue-123", other="issue-124")
    assert "identifier_mismatch" in mismatch["warnings"]
    with pytest.raises(Exception, match="allow_identifier_mismatch"):
        await _decide(
            admin, decision="same", entity="issue-123", other="issue-124", reason="x", dry_run=False
        )
    with pytest.raises(Exception, match="no decision on these names"):
        await _decide(admin, decision="revoke", entity="issue-123", reason="x", dry_run=False)


async def test_history_pages_each_list_and_finds_names_by_prefix(admin: Any, ch: Any) -> None:
    ns = admin.namespace
    names = ["svc-billing", "svc-checkout", "svc-invoicing", "svc-ledger", "svc-refund"]
    await _map(ch, "test-org", ns, *((n, n) for n in names), ("payment-ledger", "payment-ledger"))
    await _map(ch, "test-org", ns, ("payment ledger", "payment-ledger"), confidence=0.93)
    for n in names[1:]:
        await _decide(
            admin, decision="same", entity=names[0], other=n, reason="one service", dry_run=False
        )

    seen: list[str] = []
    cursor = None
    while True:
        page = await admin.call("entity.history", only="decisions", limit=2, cursor=cursor)
        seen += [d["decision_id"] for d in page["decisions"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert len(seen) == len(set(seen)) == 4
    with pytest.raises(Exception, match="CURSOR_FILTERS_CHANGED"):
        first = await admin.call("entity.history", only="decisions", limit=2)
        await admin.call(
            "entity.history", decided_by="person", limit=2, cursor=first["next_cursor"]
        )

    joins = await admin.call("entity.history", only="automatic_joins")
    assert [(j["mention"], j["confidence_band"]) for j in joins["automatic_joins"]] == [
        ("payment ledger", "medium")
    ]
    by_entity = await admin.call("entity.history", entity="payment ledger")
    assert [j["canonical"] for j in by_entity["automatic_joins"]] == ["payment-ledger"]
    assert by_entity["entity"]["members_total"] == 2

    found = await admin.call("entity.history", prefix="SVC", only="matches")
    assert {m["name"] for m in found["matches"]} == set(names)
    # one cluster, shown under the name the newest `same` keeps
    assert {m["display_name"] for m in found["matches"]} == {names[-1]}
    assert all(m["members_total"] == len(names) for m in found["matches"])
    narrowed = await admin.call("entity.history", prefix="ledger")
    # a word of a name matches as its start does; decisions narrow to the names it matches
    assert {m["name"] for m in narrowed["matches"]} == {
        "svc-ledger",
        "payment-ledger",
        "payment ledger",
    }
    assert [d["names"] for d in narrowed["decisions"]] == [["svc-billing", "svc-ledger"]]


async def test_history_page_lists_one_row_per_decision_under_a_prefix(ch: Any) -> None:
    """The store's listing on a live ClickHouse: one row per decision, the row whose name
    the prefix matches (the smaller name when both do), paged by `(name, decision_id)`,
    and the `restored` pairs a `same` in force joins again."""
    org = unique_org("ehist")
    p = {"org": org, "namespace": "ns"}
    now = datetime.now(UTC)

    def rows(kind: str, entity: str, other: str, gate: str = "") -> list[dict[str, Any]]:
        return identity.decision_rows(
            **p,
            decision_id=str(uuid.uuid4()),
            kind=kind,
            entity=entity,
            other=other,
            gate_reason=gate,
            actor="human:ana",
            source_class="asserted",
            decided_at=now,
            version=1,
        )

    await identity.insert_decision_rows(
        ch,
        [
            *rows("upgrade_separated", "issue-123", "issue-124", "digit_runs"),
            *rows("upgrade_separated", "k8s/a.yaml", "x/k8s/a.yaml", "file_paths"),
            *rows("same", "issue-123", "issue-124"),
            *rows("different", "alpha", "beta"),
        ],
    )
    separated = await identity.history_page(
        ch,
        **p,
        kinds=["upgrade_separated"],
        prefix="issue",
        include_revoked=True,
        after=None,
        limit=10,
    )
    assert [(r.name, r.restored) for r in separated] == [("issue-123", True)]
    by_segment = await identity.history_page(
        ch,
        **p,
        kinds=["upgrade_separated"],
        prefix="k8",
        include_revoked=True,
        after=None,
        limit=10,
    )
    assert [r.name for r in by_segment] == ["k8s/a.yaml"]
    counts = await identity.history_counts(ch, **p, prefix=None, exclude_restored=True)
    assert counts == {"file_paths": 1}
    first = await identity.history_page(
        ch, **p, kinds=["same", "different"], prefix=None, include_revoked=True, after=None, limit=1
    )
    rest = await identity.history_page(
        ch,
        **p,
        kinds=["same", "different"],
        prefix=None,
        include_revoked=True,
        after=(first[0].name, first[0].decision_id),
        limit=10,
    )
    assert [r.name for r in [*first, *rest]] == ["alpha", "issue-123"]
    by_id = await identity.decision_by_id(ch, **p, decision_id=first[0].decision_id)
    assert by_id is not None and by_id.kind == "different"


# Rows of `loom.entity_decisions` a granule.
_DECISION_GRANULE = 256


async def _history_reads(ch: Any, history: Any) -> tuple[Any, list[dict[str, Any]]]:
    """`history`'s answer, and the tables, rows and granules of each read it made."""
    from server.memory.app.entity_history import handle_entity_history

    tag = f"it.entity_history.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        out = await handle_entity_history(history)
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    reads = await ch.query_all(
        "SELECT tables, read_rows, ProfileEvents['SelectedMarks'] AS marks FROM system.query_log"
        " WHERE position(log_comment, {tag:String}) > 0 AND type = 'QueryFinish'"
        " AND query_kind = 'Select' AND event_time > now() - INTERVAL 10 MINUTE",
        params={"tag": tag},
    )
    return out, reads


async def test_history_prefix_reads(ch: Any) -> None:
    """A prefix narrows `decisions` and `upgrade_separated` on the decision rows the
    listing reads, never by the blocking keys: beside 100,000 names filed under the token
    `py`, and another namespace of 10,000 decision rows, no statement reads a key, each
    statement on the decisions selects at most the namespace's granules twice (its read
    and the `restored` subquery's), and decisions on names with no key are found."""
    from server.memory.api.models_entity import EntityHistoryInput

    org, ns = unique_org("ehist-reads"), "hist"
    now = datetime.now(UTC)

    def rows(
        namespace: str, kind: str, entity: str, other: str = "", gate: str = ""
    ) -> list[dict[str, Any]]:
        return identity.decision_rows(
            org=org,
            namespace=namespace,
            decision_id=str(uuid.uuid4()),
            kind=kind,
            entity=entity,
            other=other,
            gate_reason=gate,
            actor="human:ana",
            source_class="asserted",
            decided_at=now,
            version=1,
        )

    await ch.execute(
        f"INSERT INTO {identity.KEYS} (org, namespace, kind, key, clen, name)"
        " SELECT {org:String}, {ns:String}, 't', 'py', 10, concat('py hot ', toString(number))"
        " FROM numbers(100000)",
        params={"org": org, "ns": ns},
    )
    decided = [
        *rows(ns, "same", "pyramid-api", "pyramid-svc"),
        *rows(ns, "different", "python-tools", "snake-tools"),
        *rows(ns, "not_entity", "py"),
        *rows(ns, "same", "pyx-1", "pyx-2"),
        *rows(ns, "upgrade_separated", "pyx-1", "pyx-2", "digit_runs"),
        *rows(ns, "upgrade_separated", "lib/py/a.yaml", "lib/py/b.yaml", "file_paths"),
    ]
    for i in range(200):
        decided += rows(ns, "different", f"svc-{i:03d}", f"api-{i:03d}")
        decided += rows(ns, "upgrade_separated", f"svc-{i:03d}", f"svc-{i:03d}-x", "digit_runs")
    other = [r for i in range(5000) for r in rows("other", "different", f"py-{i}", f"pz-{i}")]
    await identity.insert_decision_rows(ch, decided + other)
    # One part: a statement's granules are then the rows its key range holds.
    await ch.execute(f"OPTIMIZE TABLE {identity.DECISIONS} FINAL")
    bound = 2 * (math.ceil(len(decided) / _DECISION_GRANULE) + 1)

    separated, separated_reads = await _history_reads(
        ch,
        EntityHistoryInput(
            org=org, namespace=ns, prefix="py", only="upgrade_separated", exclude_restored=True
        ),
    )
    assert [(e.mention, e.former_canonical) for e in separated.upgrade_separated] == [
        ("lib/py/a.yaml", "lib/py/b.yaml")
    ]
    assert separated.upgrade_separated_counts == {"file_paths": 1}
    listed, listed_reads = await _history_reads(
        ch, EntityHistoryInput(org=org, namespace=ns, prefix="py", only="decisions")
    )
    assert [sorted(d.names) for d in listed.decisions] == [
        ["py"],
        ["pyramid-api", "pyramid-svc"],
        ["python-tools", "snake-tools"],
        ["pyx-1", "pyx-2"],
    ]
    for reads in (separated_reads, listed_reads):
        assert not [r for r in reads if identity.KEYS in r["tables"]], reads
        on_decisions = [r for r in reads if identity.DECISIONS in r["tables"]]
        assert on_decisions and all(int(r["marks"]) <= bound for r in on_decisions), (
            bound,
            on_decisions,
        )


async def test_a_preview_counts_what_the_decision_changes(admin: Any, ch: Any) -> None:
    """A `same` over two names that each hold a value of a single-valued relation lists the
    older value as no longer current; a `different` that separates two joined names counts
    the rows stored under one name of the pair whose text names only the other."""
    await admin.memory.bulk_set(
        [
            {
                "memory_key": "old-job",
                "value": "sarah works at acme",
                "memory_type": "semantic",
                "entities": ["sarah", "acme"],
                "relations": [("sarah", "works_at", "acme")],
            },
            {
                "memory_key": "new-job",
                "value": "sarah chen works at globex",
                "memory_type": "semantic",
                "entities": ["sarah chen", "globex"],
                "relations": [("sarah chen", "works_at", "globex")],
            },
            {
                "memory_key": "residue",
                "value": "payments-ledger owns refunds",
                "memory_type": "semantic",
                "entities": ["billing-svc"],
            },
        ]
    )

    async def projected() -> bool:
        listed = await admin.call("facts.list", limit=50)
        return len(listed["rows"]) >= 2

    await eventually(projected, description="the triples projected")
    ns = admin.namespace
    await _map(
        ch,
        "test-org",
        ns,
        *((n, n) for n in ("sarah", "sarah chen", "billing-svc")),
        ("payments-ledger", "billing-svc"),
    )
    joined = await _decide(admin, decision="same", entity="sarah", other="sarah chen")
    assert joined["preview_incomplete"] == []
    assert [
        (f["subject"], f["losing_value"], f["winning_value"])
        for f in joined["facts_no_longer_current"]
    ] == [("sarah", "acme", "globex")]
    assert joined["facts_no_longer_current_total"] == 1
    assert joined["facts_by_name"]["sarah"]["triples"] == 1
    apart = await _decide(
        admin, decision="different", entity="billing-svc", other="payments-ledger"
    )
    assert apart["rows_not_separated"] == 1 and apart["preview_incomplete"] == []


@pytest.fixture
def swept(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The relink worker's cursor as this process reads it: one finished sweep that
    keyed links, so relation reads apply the support test."""
    from server.memory.app import graph_support
    from server.memory.domain.graph_relink import Cursor
    from server.workers import status_store

    async def cursor_rows(worker: str, **_: Any) -> list[str]:
        return [Cursor(1, keyed=1).text()]

    monkeypatch.setattr(status_store, "read_resume_cursors", cursor_rows)
    monkeypatch.setattr(graph_support, "_REFRESH_SECONDS", 0.0)
    graph_support.forget()
    yield
    graph_support.forget()


async def _preview(org: str, ns: str, **fields: Any) -> Any:
    """A dry run in this process, which reads the cursor `swept` reports."""
    from server.memory.api.models_entity import EntityDecideInput
    from server.memory.app.entity_decide import handle_entity_decide

    return await handle_entity_decide(EntityDecideInput(org=org, namespace=ns, **fields))


async def test_a_preview_judges_the_values_facts_list_serves(ch: Any, swept: None) -> None:
    """The values a preview judges are those `facts.list` serves: a value whose row was
    deleted, and a value naming a hidden name, neither stops being current nor stays."""
    from tests.integration.same_key._rows import NS
    from tests.integration.test_graph_relations_support import _delete, _set

    org = unique_org("edecide")
    await _map(ch, org, NS, *((n, n) for n in ("sarah", "sarah chen", "umbrella")))
    same = {"decision": "same", "entity": "sarah", "other": "sarah chen"}

    def listed(answer: Any) -> list[tuple[str, str, str]]:
        assert answer.preview_incomplete == []
        assert answer.facts_no_longer_current_total == len(answer.facts_no_longer_current)
        return [
            (f.subject, f.losing_value, f.winning_value) for f in answer.facts_no_longer_current
        ]

    await _set(org, "job", "sarah works at globex", ("sarah", "works_at", "globex"))
    await _set(org, "chen", "sarah chen works at initech", ("sarah chen", "works_at", "initech"))
    assert listed(await _preview(org, NS, **same)) == [("sarah", "globex", "initech")]

    await _delete(org, "chen")
    # The deleted row's value is still an open triple: only the support test leaves it out.
    held = await identity.subject_facts(
        ch, org=org, namespace=NS, names=["sarah chen"], supported=False
    )
    assert [o for _, _, o, _ in held] == ["initech"]
    assert listed(await _preview(org, NS, **same)) == []

    await _set(org, "next", "sarah chen works at umbrella", ("sarah chen", "works_at", "umbrella"))
    assert listed(await _preview(org, NS, **same)) == [("sarah", "globex", "umbrella")]
    await identity.insert_decision_rows(
        ch,
        identity.decision_rows(
            org=org,
            namespace=NS,
            decision_id=str(uuid.uuid4()),
            kind="not_entity",
            entity="umbrella",
            actor="human:ana",
            source_class="asserted",
            decided_at=datetime.now(UTC),
            version=1,
        ),
    )
    assert listed(await _preview(org, NS, **same)) == []


async def test_rows_not_separated_counts_served_heads(admin: Any, ch: Any) -> None:
    """The residue count of a `different` on two joined names reads each key's head: a
    deleted row, and a row whose newer version names the name it is stored under, are not
    counted."""
    ns = admin.namespace
    residue = "payments-ledger owns refunds"
    await admin.memory.bulk_set(
        [
            {
                "memory_key": k,
                "value": residue,
                "memory_type": "semantic",
                "entities": ["billing-svc"],
            }
            for k in ("live", "gone", "moved")
        ]
    )
    assert await admin.memory.delete("gone")
    await admin.memory.set("moved", "billing-svc owns refunds", entities=["billing-svc"])
    await _map(
        ch, "test-org", ns, ("billing-svc", "billing-svc"), ("payments-ledger", "billing-svc")
    )

    async def counted() -> bool:
        apart = await _decide(
            admin, decision="different", entity="billing-svc", other="payments-ledger"
        )
        return apart["rows_not_separated"] == 1 and apart["preview_incomplete"] == []

    await eventually(counted, description="one served head is residue")


async def test_a_join_a_person_decided_carries_the_decision(admin: Any, ch: Any) -> None:
    ns = admin.namespace
    await _map(ch, "test-org", ns, ("payment-ledger", "payment-ledger"))
    await _map(ch, "test-org", ns, ("pay ledger", "payment-ledger"), confidence=0.93)
    await _map(ch, "test-org", ns, ("payment ledgr", "payment-ledger"), confidence=0.92)
    await _map(ch, "test-org", ns, ("paymt ledger", "payment-ledger"), confidence=0.91)
    apart = await _decide(
        admin,
        decision="different",
        entity="pay ledger",
        other="payment-ledger",
        reason="another ledger",
        dry_run=False,
    )
    typo = await _decide(
        admin, decision="not_entity", entity="payment ledgr", reason="a typo", dry_run=False
    )
    confirmed = await _decide(
        admin,
        decision="same",
        entity="paymt ledger",
        other="payment-ledger",
        reason="one ledger",
        dry_run=False,
    )

    joins = await admin.call("entity.history", only="automatic_joins")
    assert {
        j["mention"]: j["person_decision"]["decision_id"] for j in joins["automatic_joins"]
    } == {
        "pay ledger": apart["decision_id"],
        "payment ledgr": typo["decision_id"],
        "paymt ledger": confirmed["decision_id"],
    }
    undecided = await admin.call("entity.history", only="automatic_joins", exclude_decided=True)
    assert undecided["automatic_joins"] == []
    by_entity = await admin.call("entity.history", entity="pay ledger")
    assert [
        (j["canonical"], j["person_decision"]["decision"]) for j in by_entity["automatic_joins"]
    ] == [("payment-ledger", "different")]
    by_entity = await admin.call("entity.history", entity="pay ledger", exclude_decided=True)
    assert by_entity["automatic_joins"] == []


async def test_members_stop_at_50_and_a_prefix_match_lists_its_members(admin: Any, ch: Any) -> None:
    ns = admin.namespace
    head = "svc-head"
    many = [f"svc-head-{chr(97 + i // 26)}{chr(97 + i % 26)}" for i in range(60)]
    await _map(ch, "test-org", ns, (head, head), ("todo", "todo"))
    await _map(ch, "test-org", ns, *((m, head) for m in many), ("to-do", "todo"))

    view = await admin.call("entity.history", entity=head, decided_by="person")
    assert view["entity"]["members_total"] == 61 and len(view["entity"]["members"]) == 50
    assert view["entity"]["members"][0]["name"] == head
    found = await admin.call("entity.history", prefix="todo", only="matches")
    assert [
        (m["name"], [x["name"] for x in m["members"]], m["members_total"]) for m in found["matches"]
    ] == [("todo", ["to-do"], 2)]


async def test_a_hidden_name_refuses_a_same_and_a_revoke_by_name_needs_the_id(
    admin: Any, ch: Any
) -> None:
    ns = admin.namespace
    await _map(
        ch, "test-org", ns, *((n, n) for n in ("acme-corp", "acme corporation", "acme-studio"))
    )
    hidden = await _decide(
        admin, decision="not_entity", entity="acme-corp", reason="a placeholder", dry_run=False
    )
    view = await admin.call("entity.history", entity="acme-corp")
    assert view["entity"]["hidden"]["decision_id"] == hidden["decision_id"]
    # the 409 names the decision to revoke
    with pytest.raises(Exception, match=hidden["decision_id"]):
        await _decide(admin, decision="same", entity="acme corporation", other="acme-corp")
    await _decide(
        admin,
        decision="different",
        entity="acme-corp",
        other="acme-studio",
        reason="two companies",
        dry_run=False,
    )
    with pytest.raises(Exception, match="send decision_id"):
        await _decide(admin, decision="revoke", entity="acme-corp", reason="wrong", dry_run=False)
