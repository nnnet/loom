"""The read-time identity helper (`server.memory.app.identity`): the gather's rounds and
read mode, degradation, strict reads, the far side, the caps, chunked lists, and the
names a search binds."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.core.ch_params import FIELD_BYTES
from server.memory.app import identity as identity_app
from server.observability import degradations
from server.settings import settings
from tests.unit.ch_fake import RecordingCH, identity_has_time

_AT = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _has_time(monkeypatch: pytest.MonkeyPatch) -> None:
    identity_has_time(monkeypatch)


def _decision(kind: str, entity: str, other: str = "", keep: str = "") -> dict[str, Any]:
    return {
        "decision_id": f"{kind}-{entity}-{other}",
        "kind": kind,
        "entity": entity,
        "other": other,
        "keep": keep,
        "actor": "admin@example.com",
        "decided_at": _AT,
        "revoked_at": None,
        "version": 1,
    }


def _ch(
    joins: dict[str, str] | None = None,
    *,
    made: Iterable[dict[str, Any]] = (),
    held: Iterable[str] = (),
    keys: Iterable[str] = (),
) -> RecordingCH:
    """A namespace whose map joins each mention of `joins` to its canonical, with the
    decisions `made`, the spellings `held` by searchable rows and the identity keys of
    the namespaces in `keys` in the window."""
    joins = joins or {}
    made = list(made)
    held = set(held)
    keys = set(keys)

    def forward(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {
                "mention_text": m,
                "canonical_text": joins[m],
                "strategy": "exact",
                "confidence": 1.0,
                "created_at": _AT,
            }
            for m in params["names"]
            if m in joins
        ]

    def members(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"canonical_text": c, "mention_text": m, "inner_rows": 0}
            for m, c in joins.items()
            if c in params["heads"] and m != c
        ]

    def naming(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            d
            for d in made
            if d["kind"] in params["kinds"] and {d["entity"], d["other"]} & set(params["names"])
        ]

    def hidden(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        hides = {d["entity"] for d in made if d["kind"] == "not_entity"}
        return [{"name": n} for n in params["names"] if n in hides]

    def in_window(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"key": k} for k in params["keys"] if k.rsplit("\x1f", 1)[-1] in keys]

    return (
        RecordingCH(strict=False)
        .on("namespace_write_keys", in_window)
        .on("SELECT mention_text, canonical_text, strategy", forward)
        .on("member_rows", members)
        .on("SELECT DISTINCT name FROM loom.entity_decisions", hidden)
        .on("FROM loom.entity_decisions", naming)
        .on(
            "FROM loom.memory_embeddings",
            lambda _s, p: [{"entity": s} for s in p["spellings"] if s in held],
        )
    )


async def _resolve(ch: RecordingCH, *asked: str, **kw: Any) -> identity_app.EntityIdentity:
    return await identity_app.resolve("o", "n", list(asked), op="test.read", ch=ch, **kw)


async def test_a_gather_follows_map_rows_members_and_same_decisions() -> None:
    """tom -> thomas (map), tommy -> thomas (a member of the head), and a person's
    `same` joins thomas with t.s: four names, one cluster. Fails when a round stops
    before the decision's far side or skips the head's members."""
    ch = _ch(
        {"tom": "thomas", "tommy": "thomas"},
        made=[_decision("same", "thomas", "t.s", keep="entity")],
    )
    with degradations.scoped() as notes:
        identity = await _resolve(ch, "Tom")
    assert set(identity.matching("Tom")) >= {"tom", "thomas", "tommy", "t.s"}
    assert identity.display("tom") == identity.display("t.s") == "thomas"
    assert identity.widened("Tom")
    [entry] = identity.block()
    assert entry.asked == "tom" and entry.display_name == "thomas"
    assert entry.decision is not None and entry.decision.decision == "same"
    assert notes == []


async def test_a_hidden_name_matches_nothing_and_says_so() -> None:
    ch = _ch(made=[_decision("not_entity", "misc")])
    identity = await _resolve(ch, "misc")
    assert identity.matching("misc") == ()
    [entry] = identity.block()
    assert entry.hidden and entry.members_used == ["misc"] and entry.members_total == 1


async def test_an_entry_lists_no_spelling_that_no_stored_node_holds() -> None:
    """Asked `thomas`, the read also matches the spelling `thoma`, which no map row and
    no co-occurrence names: the entry lists the cluster's stored names only. Fails when
    an entry counts a spelling no stored node holds."""
    ch = _ch({"tom": "thomas", "tommy": "thomas"})
    identity = await _resolve(ch, "thomas")
    assert "thoma" in identity.matching("thomas"), "the read still matches the spelling"
    [entry] = identity.block()
    assert sorted(entry.members_used) == ["thomas", "tom", "tommy"]
    assert entry.members_total == 3


@pytest.mark.parametrize("held_by", ["its own map row", "a co-occurrence", "a served row"])
async def test_an_entry_lists_a_spelling_alone_in_its_cluster_that_a_stored_node_holds(
    held_by: str,
) -> None:
    """Asked `thomas`, the spelling `thoma` is alone in its cluster but a stored node
    holds it: through its own map row, a co-occurrence, or a row the answer served. The
    entry lists and counts it. Fails when an entry drops a stored spelling for being
    alone in its cluster."""
    joins = {"tom": "thomas", "tommy": "thomas"}
    ch = _ch({**joins, "thoma": "thoma"} if held_by == "its own map row" else joins)
    if held_by == "a co-occurrence":
        ch.on(
            "FROM loom.entity_degree",
            lambda _s, p: [{"entity": n, "n": 2} for n in p["names"] if n == "thoma"],
        )
    identity = await _resolve(ch, "thomas")
    [entry] = identity.block(matched=["thoma"] if held_by == "a served row" else ())
    assert sorted(entry.members_used) == ["thoma", "thomas", "tom", "tommy"]
    assert entry.members_total == 4


async def test_a_namespace_in_the_window_reads_its_decisions_sequentially() -> None:
    """I11: the key read runs beside round 1; a namespace whose key is in the window reads
    round 1's decisions again with sequential consistency, and every later round's. Map
    reads stay plain. Fails when the decisions are read plainly or round 1 waits on the
    key read."""
    modes: list[tuple[str, bool]] = []
    ch = _ch({"tom": "thomas"}, made=[_decision("same", "thomas", "ts")], keys=["n"])

    def track(name: str, needle: str) -> None:
        route = next(r for r in ch._routes if r.needle == needle)
        answer = route.answer

        def recorded(sql: str, params: dict[str, Any]) -> Any:
            modes.append((name, sequential_reads_active()))
            return answer(sql, params) if callable(answer) else answer

        route.answer = recorded

    track("map", "SELECT mention_text, canonical_text, strategy")
    track("decisions", "FROM loom.entity_decisions")
    if not settings.ch_read_your_writes:
        pytest.skip("read-your-writes is off: no key is read")
    identity = await _resolve(ch, "tom")
    assert identity.sequential
    decisions = [seq for name, seq in modes if name == "decisions"]
    assert decisions[0] is False and all(decisions[1:]) and len(decisions) >= 2
    assert not any(seq for name, seq in modes if name == "map")
    plain = await _resolve(_ch({"tom": "thomas"}), "tom")
    assert not plain.sequential


async def test_a_failed_read_answers_names_as_written() -> None:
    def down(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("down")

    ch = RecordingCH(strict=False).on("entity_canonical_map", down)
    with degradations.scoped() as notes:
        identity = await _resolve(ch, "Tomas")
    assert identity.degraded
    assert set(identity.matching("Tomas")) == {"tomas", "toma"}
    assert identity.block() == []
    assert [str(n) for n in notes] == ["test.read: identity_unavailable (RuntimeError)"]


async def test_a_slow_read_runs_out_of_its_slice_scaled_as_op_budgets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A map read slower than the 50 ms slice degrades at a multiplier of 1 and not at 20."""

    class Slow(RecordingCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
            if "entity_canonical_map" in sql:
                await asyncio.sleep(0.1)
            return await super().query_all(sql, params, **kw)

    monkeypatch.setattr(settings, "latency_budget_multiplier", 1.0)
    with degradations.scoped() as notes:
        identity = await _resolve(Slow(strict=False), "tom")
    assert identity.degraded
    assert [str(n) for n in notes] == ["test.read: identity_unavailable (TimeoutError)"]

    monkeypatch.setattr(settings, "latency_budget_multiplier", 20.0)
    with degradations.scoped() as notes:
        identity = await _resolve(Slow(strict=False), "tom")
    assert not identity.degraded
    assert list(notes) == []


async def test_a_strict_read_raises_instead_of_degrading() -> None:
    def down(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("down")

    ch = RecordingCH(strict=False).on("entity_canonical_map", down)
    with pytest.raises(identity_app.IdentityUnavailable):
        await _resolve(ch, "tom", strict=True)


async def test_the_far_side_is_read_for_names_the_gather_did_not_reach() -> None:
    ch = _ch(made=[_decision("not_entity", "misc"), _decision("not_entity", "tom")])
    identity = await _resolve(ch, "tom")
    before = len(ch.statements("SELECT DISTINCT name"))
    hidden = await identity_app.hidden_among(identity, ["tom", "misc", "acme"], op="t", ch=ch)
    assert hidden == {"tom", "misc"}
    [far] = ch.statements("SELECT DISTINCT name")[before:]
    assert far.params["names"] == ["acme", "misc"], "a gathered name is not read again"


async def test_a_frontier_read_in_the_window_gets_the_fresh_slice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§1.13: `widen` and `hidden_among` read decisions sequentially for an identity in the
    window, so they get the fresh slice. Fails when a far-side read slower than the plain
    slice hides nothing in the 20 s after a decision."""

    class SlowDecisions(RecordingCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
            if "FROM loom.entity_decisions" in sql:
                await asyncio.sleep(0.15)
            return await super().query_all(sql, params, **kw)

    inner = _ch(made=[_decision("not_entity", "misc")])
    ch = SlowDecisions(strict=False)
    ch._routes = inner._routes
    # 100 ms plain slice and 200 ms fresh slice around a 150 ms decision read
    monkeypatch.setattr(settings, "latency_budget_multiplier", 2.0)
    fresh = identity_app.EntityIdentity("o", "n", sequential=True)
    plain = identity_app.EntityIdentity("o", "n", sequential=False)
    with degradations.scoped() as notes:
        assert await identity_app.hidden_among(fresh, ["misc"], op="t", ch=ch) == {"misc"}
        assert (await identity_app.widen(fresh, ["misc"], op="t", ch=ch)).hidden("misc")
    assert list(notes) == []
    with degradations.scoped() as notes:
        assert await identity_app.hidden_among(plain, ["misc"], op="t", ch=ch) == set()
    assert [str(n) for n in notes] == ["t: identity_unavailable (TimeoutError)"]


async def test_a_frontier_name_brings_its_whole_cluster() -> None:
    """A three-name star (tom -> thomas, tommy -> thomas) reached through a member: one
    `widen` gathers the head's other member too, so a walk leaves from all three. Fails
    when the round reads the head's members before it reads the member's own map row."""
    ch = _ch({"tom": "thomas", "tommy": "thomas"})
    identity = await _resolve(ch, "alice")
    widened = await identity_app.widen(identity, ["tommy"], op="t", ch=ch)
    assert set(widened.names_for("tommy")) == {"tommy", "thomas", "tom"}
    assert widened.display("tom") == widened.display("tommy") == "thomas"


async def test_a_read_that_asked_no_name_reads_its_key_beside_its_far_side() -> None:
    """With no name asked, `resolve` reads nothing, so the read's own statement waits for
    no key read. Its far-side read runs the key read beside the names, and reads the
    names again sequentially when the key is in the window. Fails when the key is read
    before the read's statement, or a far side inside the window is read plainly."""
    if not settings.ch_read_your_writes:
        pytest.skip("read-your-writes is off: no key is read")
    modes: list[bool] = []
    ch = _ch(made=[_decision("not_entity", "misc")], keys=["n"])
    route = next(
        r for r in ch._routes if r.needle == "SELECT DISTINCT name FROM loom.entity_decisions"
    )
    answer = route.answer

    def recorded(sql: str, params: dict[str, Any]) -> Any:
        modes.append(sequential_reads_active())
        return answer(sql, params) if callable(answer) else answer

    route.answer = recorded
    identity = await _resolve(ch)
    assert ch.calls == [] and identity.sequential is None
    assert await identity_app.hidden_among(identity, ["misc", "acme"], op="t", ch=ch) == {"misc"}
    assert len(ch.statements("namespace_write_keys")) == 1
    assert modes == [False, True], "read plainly beside the key, then again sequentially"
    outside = _ch(made=[_decision("not_entity", "misc")])
    assert await identity_app.hidden_among(identity, ["misc"], op="t", ch=outside) == {"misc"}
    assert len(outside.statements("SELECT DISTINCT name")) == 1


async def test_an_unread_far_side_hides_nothing() -> None:
    def down(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("down")

    identity = await _resolve(_ch(), "tom")
    ch = RecordingCH(strict=False).on("SELECT DISTINCT name", down)
    with degradations.scoped() as notes:
        assert await identity_app.hidden_among(identity, ["misc"], op="t", ch=ch) == set()
    assert [str(n) for n in notes] == ["t: identity_unavailable (RuntimeError)"]
    # `entity.decide`'s preview reads it strictly: the count is then named incomplete.
    with degradations.scoped() as notes, pytest.raises(identity_app.IdentityUnavailable):
        await identity_app.hidden_among(identity, ["misc"], op="t", ch=ch, strict=True)
    assert list(notes) == []


async def test_a_cut_gather_still_reads_whether_its_last_names_are_hidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chain of `same` decisions longer than the rounds allow: the gather is capped, and
    its closing read fetches the not_entity decisions of the names no round read, so
    no hidden name is a display name. Fails when the last names' hidden state is unknown."""
    monkeypatch.setattr(identity_app, "ROUNDS", 2)
    chain = [_decision("same", f"n{i}", f"n{i + 1}", keep="entity") for i in range(5)]
    ch = _ch(made=[*chain, _decision("not_entity", "n2")])
    identity = await _resolve(ch, "n0")
    assert identity.capped
    assert identity.hidden("n2")
    closing = [
        s
        for s in ch.statements("FROM loom.entity_decisions")
        if s.params.get("kinds") == ["not_entity"]
    ]
    assert closing and closing[-1].params["names"] == ["n2"]
    with degradations.scoped() as notes:
        identity_app.note_capped("test.read", identity, ["n0"])
    assert [str(n) for n in notes] == ["test.read: identity_capped"]


async def test_long_names_are_read_in_chunks_that_each_fit_one_field() -> None:
    """I65: every list a gather binds is split so each chunk fits one form field."""
    names = [f"name {i:04d} " + "x" * 230 for i in range(300)]
    ch = _ch()
    await identity_app.resolve("o", "n", names, op="t", ch=ch)
    forward = ch.statements("SELECT mention_text, canonical_text, strategy")
    assert len(forward) > 1
    assert all(sum(len(n) + 4 for n in s.params["names"]) <= FIELD_BYTES for s in forward)
    assert {n for s in forward for n in s.params["names"]} >= set(names)


async def test_a_search_binds_asked_names_first_then_held_spellings_and_the_cluster() -> None:
    """I52: the asked names' canonical forms lead; a spelling no map row holds joins only
    when a searchable row names it; a mapped one joins with its cluster. Fails when
    an unheld spelling dilutes the filter or the asked name is not first."""
    ch = _ch({"tommy": "tomas", "repo": "repo"}, held=["toma"])
    found, by_ns = await identity_app.search_names(
        "o", ["n"], ["Tomas", "repos", "bart"], op="t", ch=ch
    )
    names = by_ns["n"]
    assert names[:3] == ["tomas", "repos", "bart"]
    assert set(names) == {"tomas", "repos", "bart", "toma", "tommy", "repo"}
    assert "barts" not in names, "no row holds it"
    assert found["n"].asked == ("tomas", "repos", "bart")


async def test_a_cluster_above_the_cap_is_cut_with_a_note_not_refused() -> None:
    """The asked name first, at most 256 names, and `identity_capped` noted where an
    alias expansion above 256 used to be refused."""
    letters = "abcdefghijklmnopqrst"
    joins = {f"alias {a}{b}": "noah" for a in letters for b in letters[:15]}
    ch = _ch(joins)
    with degradations.scoped() as notes:
        _, by_ns = await identity_app.search_names("o", ["n"], ["noah"], op="memory.search", ch=ch)
    assert by_ns["n"][0] == "noah"
    assert len(by_ns["n"]) == 256
    assert "memory.search: identity_capped" in [str(n) for n in notes]


async def test_each_namespace_binds_its_own_names() -> None:
    """I10: a join in one namespace never widens another's names."""
    joined = _ch({"tom": "thomas"})
    plain = _ch()

    class ByNamespace(RecordingCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
            ch = joined if (params or {}).get("ns") == "a" else plain
            return await ch.query_all(sql, params, **kw)

    _, by_ns = await identity_app.search_names("o", ["a", "b"], ["tom"], op="t", ch=ByNamespace())
    assert "thomas" in by_ns["a"]
    assert "thomas" not in by_ns["b"]


async def test_an_extracted_name_is_listed_only_when_hidden() -> None:
    """R1.11a: a query entity the server extracted gets an identity entry only when a
    person hides it; a widened one is matched through its cluster but not listed. Fails
    when every extracted name with aliases gets an entry."""
    ch = _ch({"tom": "thomas"}, made=[_decision("not_entity", "misc")])
    found, by_ns = await identity_app.search_names(
        "o", ["n"], [], extracted=["Tom", "misc"], op="t", ch=ch
    )
    identity = found["n"]
    assert identity.asked == () and identity.extracted == ("tom", "misc")
    [entry] = identity.block()
    assert entry.asked == "misc" and entry.hidden
    assert {"tom", "thomas"} <= set(by_ns["n"]) and "misc" not in by_ns["n"]
    assert identity_app.visible_names(found) == ["tom"]


async def test_a_narrowed_entry_names_only_the_asked_name_and_what_the_rows_matched() -> None:
    """Under a read scope narrowed to one user, an entry lists the asked name and the
    stored names the answer's own rows matched, and shows the asked name: the cluster's
    other names come from the whole namespace. Fails when a narrowed entry lists a name
    no served row holds."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters

    ch = _ch(
        {"tom": "thomas", "tommy": "thomas"},
        made=[_decision("same", "thomas", "t.s", keep="entity")],
    )
    identity = await _resolve(ch, "tom")
    one_user = ReadFilters(scope="own_user", user_id="u1", session_id=None)

    [entry] = identity.block(scope=one_user, matched={"tommy", "unrelated"})
    assert entry.display_name == "tom"
    assert entry.members_used == ["tom", "tommy"] and entry.members_total == 2
    assert entry.decision is not None, "the decision reference names no content and stays"
    assert identity.block(scope=one_user, matched=set()) == [], "nothing matched: no entry"

    [whole] = identity.block(scope=WHOLE_NAMESPACE, matched=set())
    assert whole.display_name == "thomas" and whole.members_total == 4


async def test_the_fresh_slice_starts_when_the_key_read_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§1.13: once the key read says a decision landed within the window, the read gets
    the fresh slice at once, not after its first round's slower reads. Fails when a
    first round slower than the plain slice degrades a namespace in the window."""
    if not settings.ch_read_your_writes:
        pytest.skip("read-your-writes is off: no key is read")

    class SlowMap(RecordingCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
            if "SELECT mention_text, canonical_text, strategy" in sql:
                await asyncio.sleep(0.15)
            return await super().query_all(sql, params, **kw)

    def slow(keys: Iterable[str]) -> SlowMap:
        inner = _ch(keys=keys)
        ch = SlowMap(strict=False)
        ch._routes = inner._routes
        return ch

    # 100 ms plain slice and 200 ms fresh slice around a 150 ms map read
    monkeypatch.setattr(settings, "latency_budget_multiplier", 2.0)
    with degradations.scoped() as notes:
        fresh = await _resolve(slow(["n"]), "tom")
    assert not fresh.degraded and fresh.sequential
    assert list(notes) == []

    with degradations.scoped() as notes:
        plain = await _resolve(slow([]), "tom")
    assert plain.degraded


async def test_the_namespace_mapping_joins_every_mapped_name_and_hides_marked_ones() -> None:
    """The communities pass, the export and consolidation map every name through the
    whole namespace's joins and decisions, read the decisions again sequentially when
    the identity key is in the window, and read the degree of every name they name.
    Fails when a join or a `same` is left out, a hidden name shows, or the decisions are
    read only plainly in the window."""
    modes: list[bool] = []
    made = [_decision("same", "thomas", "ts", keep="entity"), _decision("not_entity", "misc")]

    def decided(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        modes.append(sequential_reads_active())
        return made

    joins = [
        {
            "mention_text": "tom",
            "canonical_text": "thomas",
            "strategy": "exact",
            "confidence": 1.0,
            "created_at": _AT,
        }
    ]
    ch = (
        RecordingCH()
        .on("namespace_write_keys", lambda _s, p: [{"key": k} for k in p["keys"]])
        .on("mention_text != canonical_text", joins)
        .on("FROM loom.entity_decisions FINAL", decided)
        .on("loom.entity_degree", lambda _s, p: [{"entity": n, "n": 1} for n in p["names"]])
    )
    names = await identity_app.namespace_mapping("o", "n", ch=ch)
    assert names.display("tom") == names.display("ts") == "thomas"
    assert names.hidden("misc") and not names.hidden("tom")
    assert names.display("ada") == "ada"
    assert modes == ([False, True] if settings.ch_read_your_writes else [False])
