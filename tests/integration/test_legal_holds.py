"""Legal holds against a running server: a held document is not deleted, moved or stripped
of the source tag its hold covers it by, under either memory authority; the hold ops read,
change and release a hold, and answer `on_hold` to a namespace admin only. Holds are seeded
into loom.legal_holds directly, which writes kinds no placement does;
`test_erasure_legal_holds.py` places them through `knowledge.legal_hold.place`."""

from __future__ import annotations

import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration._resources import unique_org  # noqa: E402

ORG = unique_org("holds")
COLUMNS = [
    "org",
    "namespace",
    "hold_no",
    "state",
    "reason",
    "targets",
    "placed_by",
    "placed_at",
    "updated_by",
    "updated_at",
    "version",
]


def _seed(
    ch_client: Any, ns: str, no: int, *targets: tuple[str, str], state: str = "active"
) -> None:
    """One version of a hold: the columns a hold needs; the rest take their defaults."""
    now = datetime.now(UTC).replace(tzinfo=None)
    ch_client.insert(
        "loom.legal_holds",
        [
            [
                ORG,
                ns,
                no,
                state,
                "Matter 2026-14",
                [(k, v, "") for k, v in targets],
                "human:ana@acme.com",
                now,
                "human:ana@acme.com",
                now,
                time.time_ns(),
            ]
        ],
        column_names=COLUMNS,
    )


def _admin(mint_test_token: Any, *namespaces: str) -> str:
    """A namespace admin's token: only an admin reads and changes holds."""
    return mint_test_token(
        org=ORG, namespaces=list(namespaces), roles=["admin"], subject="ana@acme.com"
    )


async def _post(a: Any, op: str, ns: str, **body: Any) -> dict[str, Any]:
    return await a.transport.post(f"/v1/{op}", {"org": ORG, "namespace": ns, **body})


async def _add(a: Any, ns: str, uri: str, tags: list[str]) -> None:
    await _post(
        a, "knowledge.add", ns, source_uri=uri, content=f"Text of {uri}.", title=uri, tags=tags
    )


async def _refused(a: Any, op: str, ns: str, **body: Any) -> Any:
    from loom.errors import LoomError

    with pytest.raises(LoomError) as e:
        await _post(a, op, ns, **body)
    return e.value


async def _live(a: Any, ns: str, uri: str) -> bool:
    got = await _post(a, "knowledge.get", ns, source_uri=uri)
    return bool(got.get("found")) and not got.get("superseded")


@pytest.mark.asyncio
async def test_a_held_document_is_not_deleted_moved_or_retagged(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    from loom import Agent

    tag = uuid.uuid4().hex[:6]
    ns, other = f"lh-{tag}", f"lh-to-{tag}"
    held, free, named = f"doc://held-{tag}.md", f"doc://free-{tag}.md", f"doc://named-{tag}.md"
    admin = _admin(mint_test_token, ns, other)
    async with Agent(
        org=ORG, namespace=ns, agent="w", base_url=control_plane_url, api_key=admin
    ) as a:
        await _add(a, ns, held, ["source:weekly-planning"])
        await _add(a, ns, free, [])
        await _add(a, ns, named, [])
        await _post(a, "namespace.register", other, owner_email="ana@acme.com")
        _seed(ch_client, ns, 1, ("source", "weekly-planning"), ("document", named))

        e = await _refused(a, "knowledge.delete", ns, source_uri=held)
        assert (e.code, e.detail["held"], e.detail["hold_ids"]) == ("LEGAL_HOLD", [held], ["H-1"])
        e = await _refused(a, "knowledge.bulk_delete", ns, source_uris=[free, held, named])
        assert e.code == "LEGAL_HOLD" and e.detail["held"] == [held, named]
        assert e.detail["held_count"] == 2
        e = await _refused(a, "knowledge.move", ns, to_namespace=other, source_uris=[held])
        assert e.code == "LEGAL_HOLD"
        e = await _refused(a, "knowledge.update_metadata", ns, source_uri=held, tags=["team"])
        assert e.code == "LEGAL_HOLD"
        for uri in (held, free, named):
            assert await _live(a, ns, uri), uri

        # Adding a tag, or editing a free document, is never refused.
        await _post(
            a,
            "knowledge.update_metadata",
            ns,
            source_uri=held,
            tags=["source:weekly-planning", "team"],
        )
        out = await _post(a, "knowledge.delete", ns, source_uri=free)
        assert out["deleted"] is True
        # A document no hold covers is restored as before.
        back = await _post(a, "knowledge.restore", ns, source_uri=free)
        assert back["restored"] is True and await _live(a, ns, free)


@pytest.mark.asyncio
async def test_a_second_hold_keeps_a_document_the_first_lets_go(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """Hold numbers restart in each namespace; releasing H-1 leaves H-2's document held."""
    from loom import Agent

    tag = uuid.uuid4().hex[:6]
    ns, elsewhere = f"lh-two-{tag}", f"lh-else-{tag}"
    uri = f"doc://both-{tag}.md"
    async with Agent(
        org=ORG,
        namespace=ns,
        agent="w",
        base_url=control_plane_url,
        api_key=_admin(mint_test_token, ns, elsewhere),
    ) as a:
        await _add(a, ns, uri, ["source:weekly-planning"])
        await _add(a, elsewhere, uri, [])
        _seed(ch_client, ns, 1, ("source", "weekly-planning"))
        _seed(ch_client, ns, 2, ("document", uri))
        _seed(ch_client, elsewhere, 1, ("document", uri))

        released = await _post(a, "knowledge.legal_hold.release", ns, hold_id="H-1")
        assert released["released"] is True
        assert released["would_run"]["let_go_kept"] == [{"hold_id": "H-2", "documents": 1}]
        e = await _refused(a, "knowledge.delete", ns, source_uri=uri)
        assert (e.code, e.detail["hold_ids"]) == ("LEGAL_HOLD", ["H-2"])
        listed = await _post(a, "knowledge.legal_hold.list", ns, namespaces=[ns, elsewhere])
        assert sorted((h["namespace"], h["hold_id"]) for h in listed["holds"]) == [
            (elsewhere, "H-1"),
            (ns, "H-2"),
        ]


@pytest.mark.asyncio
async def test_a_hold_this_build_cannot_read_refuses_deletes_and_moves(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A target of a kind this build does not know means every document of the namespace
    is held, until a newer version of the hold reads."""
    from loom import Agent

    tag = uuid.uuid4().hex[:6]
    ns, other = f"lh-unread-{tag}", f"lh-unread-to-{tag}"
    uri = f"doc://free-{tag}.md"
    async with Agent(
        org=ORG,
        namespace=ns,
        agent="w",
        base_url=control_plane_url,
        api_key=_admin(mint_test_token, ns, other),
    ) as a:
        await _add(a, ns, uri, [])
        await _post(a, "namespace.register", other, owner_email="ana@acme.com")
        _seed(ch_client, ns, 999, ("person", "x"))

        for op, body in (
            ("knowledge.delete", {"source_uri": uri}),
            ("knowledge.move", {"source_uris": [uri], "to_namespace": other}),
        ):
            e = await _refused(a, op, ns, **body)
            assert e.code == "HOLDS_UNREADABLE", op
            assert e.detail["retry_after_s"] == 5, op
        assert await _live(a, ns, uri)

        _seed(ch_client, ns, 999, state="released")
        out = await _post(a, "knowledge.delete", ns, source_uri=uri)
        assert out["deleted"] is True


@pytest.mark.asyncio
async def test_the_hold_ops_read_change_and_release_a_hold(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    from loom import Agent

    tag = uuid.uuid4().hex[:6]
    ns = f"lh-ops-{tag}"
    a1, a2, named = f"doc://a1-{tag}.md", f"doc://a2-{tag}.md", f"doc://named-{tag}.md"
    async with Agent(
        org=ORG,
        namespace=ns,
        agent="w",
        base_url=control_plane_url,
        api_key=_admin(mint_test_token, ns),
    ) as a:
        await _add(a, ns, a1, ["source:weekly-planning"])
        await _add(a, ns, a2, ["source:weekly-planning", "source:other"])
        await _add(a, ns, named, [])
        _seed(ch_client, ns, 1, ("source", "weekly-planning"), ("document", named))

        listed = await _post(a, "knowledge.legal_hold.list", ns)
        assert listed["placement"] == "open"
        (hold,) = listed["holds"]
        assert (hold["hold_id"], hold["documents"]) == ("H-1", 3)
        assert {c["target"]: c["documents"] for c in hold["coverage"]} == {
            "source:weekly-planning": 2,
            f"document:{named}": 1,
        }
        got = await _post(a, "knowledge.legal_hold.get", ns, hold_id="h-1", documents=True)
        assert sorted(d["source_uri"] for d in got["documents"]) == sorted([a1, a2, named])
        assert got["hold"]["targets"][1]["title"] == named

        doc = await _post(a, "knowledge.get", ns, source_uri=a1)
        assert (doc["on_hold"], doc["hold_ids"]) == (True, ["H-1"])

        draft = await _post(
            a,
            "knowledge.legal_hold.place",
            ns,
            reason="Matter 2026-15",
            targets=[{"kind": "document", "value": a1}],
            dry_run=True,
        )
        assert draft["placed"] is False and draft["hold"]["documents"] == 1

        changed = await _post(
            a,
            "knowledge.legal_hold.update",
            ns,
            hold_id="H-1",
            remove_targets=[{"kind": "document", "value": named}],
        )
        assert changed["changed"] is True and changed["would_run"]["documents_let_go"] == 1
        out = await _post(a, "knowledge.delete", ns, source_uri=named)
        assert out["deleted"] is True

        released = await _post(a, "knowledge.legal_hold.release", ns, hold_id="H-1")
        assert released["released"] is True and released["would_run"]["documents_let_go"] == 2
        again = await _post(a, "knowledge.legal_hold.release", ns, hold_id="H-1")
        assert again["released"] is False
        doc = await _post(a, "knowledge.get", ns, source_uri=a1)
        assert (doc["on_hold"], doc["hold_ids"]) == (False, [])
        out = await _post(a, "knowledge.delete", ns, source_uri=a1)
        assert out["deleted"] is True

    writer = mint_test_token(
        org=ORG, namespaces=[ns], roles=["writer"], subject=f"w-{tag}@acme.com"
    )
    async with Agent(
        org=ORG, namespace=ns, agent="w", base_url=control_plane_url, api_key=writer
    ) as w:
        doc = await _post(w, "knowledge.get", ns, source_uri=a2)
        assert "on_hold" not in doc and "hold_ids" not in doc
        e = await _refused(w, "knowledge.legal_hold.list", ns)
        assert e.code == "AUTH_INSUFFICIENT"


@pytest.mark.asyncio
async def test_a_writers_refusal_names_no_hold(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    from loom import Agent

    tag = uuid.uuid4().hex[:6]
    ns, uri = f"lh-w-{tag}", f"doc://held-{tag}.md"
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await _add(a, ns, uri, [])
    _seed(ch_client, ns, 1, ("document", uri))
    writer = mint_test_token(
        org=ORG, namespaces=[ns], roles=["writer"], subject=f"w-{tag}@acme.com"
    )
    async with Agent(
        org=ORG, namespace=ns, agent="w", base_url=control_plane_url, api_key=writer
    ) as w:
        e = await _refused(w, "knowledge.delete", ns, source_uri=uri)
    assert e.code == "LEGAL_HOLD" and "hold_ids" not in e.detail
    assert str(e.detail.get("message", "")).startswith(
        "A namespace admin has preserved this document"
    )
