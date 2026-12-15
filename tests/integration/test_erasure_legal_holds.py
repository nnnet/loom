"""Erasures under legal hold against a running server, under either memory authority (CI
runs the file in the ClickHouse parts and in `integration-postgres`): a hold placed
through `knowledge.legal_hold.place` keeps its documents out of a namespace's and a
user's erasure, which completes, reports the documents it skipped and passes its census;
releasing the hold lets the release leg finish the erasure, after which nothing of the
documents is left and the census passes again. A user's name on a held document someone
else wrote stays until the release, as the document does. A hold this build cannot read
refuses the erasure with nothing recorded, and a held namespace refuses its removal.
Who reads the hold fields is the cross-principal leakage suite's case: these parts run
with auth off.

The release leg runs in this process (`hold_waits.run_released`), on this test's
namespace only, so another test's waits are left alone. Skips without LOOM_CH_HOST.
"""

from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._in_process import run
from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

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


class _Api:
    """One principal's calls to the server under test."""

    def __init__(self, url: str, token: str, org: str, ns: str) -> None:
        self.url, self.org, self.ns = url, org, ns
        self.headers = {"Authorization": f"Bearer {token}"}

    def call(self, op: str, **body: Any) -> httpx.Response:
        sent = {"org": self.org, "namespace": self.ns, **body}
        # An erasure under the Postgres authority first waits out every copier.
        return httpx.post(f"{self.url}/v1/{op}", json=sent, headers=self.headers, timeout=300.0)

    def ok(self, op: str, **body: Any) -> dict[str, Any]:
        r = self.call(op, **body)
        assert r.status_code == 200, r.text[:600]
        return r.json()

    def live(self, uri: str) -> bool:
        got = self.ok("knowledge.get", source_uri=uri)
        return bool(got.get("found")) and not got.get("superseded")

    def add(self, uri: str) -> None:
        self.ok(
            "knowledge.add",
            source_uri=uri,
            title=uri,
            content=f"Planning notes of {uri}.\n\nThey name the launch date and its owner.",
        )


def _admin(url: str, mint: Any, org: str, ns: str) -> _Api:
    token = mint(
        org=org,
        namespaces=["*"],
        roles=["org_admin", "admin", "writer"],
        subject="ana@acme.com",
        is_service_account=False,
    )
    return _Api(url, token, org, ns)


def _place(api: _Api, *uris: str) -> str:
    out = api.ok(
        "knowledge.legal_hold.place",
        reason="Matter 2026-14",
        targets=[{"kind": "document", "value": u} for u in uris],
    )
    assert out["placed"] is True, out
    return str(out["hold"]["hold_id"])


def _release(api: _Api, hold_id: str) -> dict[str, Any]:
    """A release confirmed with its dry run's hash."""
    preview = api.ok("knowledge.legal_hold.release", hold_id=hold_id, dry_run=True)
    digest = preview["would_run"]["preview_sha256"]
    return api.ok(
        "knowledge.legal_hold.release", hold_id=hold_id, confirm=hold_id, preview_sha256=digest
    )


def _rows(ch_client: Any, table: str, org: str, ns: str, uri: str) -> int:
    return int(
        ch_client.query(
            f"SELECT count() FROM {table} WHERE org = {{o:String}} AND namespace = {{n:String}}"
            " AND source_uri = {u:String}",
            parameters={"o": org, "n": ns, "u": uri},
        ).result_rows[0][0]
    )


def _versions_left(ch_client: Any, org: str, ns: str, uri: str) -> int:
    """`loom.chunk_terms` rows of the document's versions, its posting rows included
    (they store no address)."""
    return int(
        ch_client.query(
            "SELECT count() FROM loom.chunk_terms WHERE org = {o:String} AND namespace ="
            " {n:String} AND version_id IN (SELECT DISTINCT version_id FROM loom.chunk_terms"
            " WHERE org = {o:String} AND namespace = {n:String} AND source_uri = {u:String})",
            parameters={"o": org, "n": ns, "u": uri},
        ).result_rows[0][0]
    )


def _leg(org: str, ns: str) -> int:
    """One release-leg call over this namespace's waiting erasures."""
    from server.erasure.app import hold_waits

    return run(lambda: hold_waits.run_released(org, ns))


def _census(org: str, scope_type: str, scope: str) -> dict[str, int]:
    """The scope's census once more, less `loom.read_receipts`: the test's own reads since
    the erasure wrote receipts in the namespace."""
    from server.erasure.app import saga_steps
    from server.erasure.store import census

    async def count() -> dict[str, int]:
        spellings = (
            await saga_steps.folded_spellings(org, scope) if scope_type == "user_id" else None
        )
        out = await census.residue_census(org, scope_type, scope, spellings=spellings)
        out.pop("loom.read_receipts", None)
        return out

    return run(count)


def _left(census: dict[str, int]) -> dict[str, int]:
    return {table: n for table, n in census.items() if n}


def _seed_unreadable(ch_client: Any, org: str, ns: str) -> None:
    """A hold whose target kind this build does not know: every document is held."""
    now = datetime.now(UTC).replace(tzinfo=None)
    ch_client.insert(
        "loom.legal_holds",
        [
            [
                org,
                ns,
                999,
                "active",
                "Matter 2026-14",
                [("person", "x", "")],
                "human:ana@acme.com",
                now,
                "human:ana@acme.com",
                now,
                time.time_ns(),
            ]
        ],
        column_names=COLUMNS,
    )


@pytest.mark.slow
def test_a_namespace_erasure_skips_a_held_document_and_finishes_when_released(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    org, tag = unique_org("eraseheld"), uuid.uuid4().hex[:6]
    ns = f"eh-{tag}"
    held, free = f"doc://held-{tag}.md", f"doc://free-{tag}.md"
    api = _admin(control_plane_url, mint_test_token, org, ns)
    api.add(held)
    api.add(free)
    listed = api.ok("knowledge.legal_hold.list")
    assert listed["placement"] == "open"
    assert _place(api, held) == "H-1"
    assert _versions_left(ch_client, org, ns, held) > 0

    out = api.ok(
        "erasure.request", scope_type="namespace", scope_value=ns, requester="ops@acme.com"
    )
    assert out["status"] == "completed", out
    status = api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert status["held_skipped"] == 1
    assert status["waiting_on_holds"] == [
        {"hold_id": "H-1", "namespace": ns, "documents": 1, "turns": 0}
    ]
    assert status["holds_partial"] is False
    # The held document stays whole, chunk terms and posting rows included; the other is
    # gone, and the census passed without counting what the hold keeps.
    assert api.live(held) and not api.live(free)
    assert _rows(ch_client, "loom.chunks", org, ns, held) > 0
    assert _versions_left(ch_client, org, ns, held) > 0
    assert _rows(ch_client, "loom.documents", org, ns, free) == 0
    assert _left(out["census"]) == {}
    got = api.ok("knowledge.legal_hold.get", hold_id="H-1")
    (waiting,) = got["hold"]["waiting_erasures"]
    assert (waiting["erasure_id"], waiting["documents"]) == (out["erasure_id"], 1)
    # The namespace stays while the hold keeps a document of it.
    refused = api.call("namespace.delete")
    assert refused.status_code == 423, refused.text[:400]
    assert refused.json()["detail"]["hold_ids"] == ["H-1"]

    released = _release(api, "H-1")
    assert released["released"] is True
    assert _leg(org, ns) == 1
    for table in ("loom.documents", "loom.chunks"):
        assert _rows(ch_client, table, org, ns, held) == 0, table
    assert ch_client.query(
        "SELECT count() FROM loom.chunk_terms WHERE org = {o:String} AND namespace = {n:String}",
        parameters={"o": org, "n": ns},
    ).result_rows == [(0,)]
    status = api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert status["held_skipped"] == 1 and "waiting_on_holds" not in status
    assert _left(_census(org, "namespace", ns)) == {}
    assert _leg(org, ns) == 0


@pytest.mark.slow
def test_a_users_erasure_skips_their_held_upload_and_finishes_when_released(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    org, tag = unique_org("eraseheldu"), uuid.uuid4().hex[:6]
    ns, user = f"ehu-{tag}", f"u-{tag}"
    held, own = f"doc://upload-{tag}.md", f"doc://own-{tag}.md"
    writer = mint_test_token(
        org=org,
        namespaces=[ns],
        roles=["writer"],
        subject=f"{user}@acme.com",
        read_user_id=user,
        is_service_account=False,
    )
    author = _Api(control_plane_url, writer, org, ns)
    author.add(held)
    author.add(own)
    api = _admin(control_plane_url, mint_test_token, org, ns)
    assert _place(api, held) == "H-1"

    out = api.ok("erasure.request", scope_type="user_id", scope_value=user, requester="ops")
    assert out["status"] == "completed", out
    status = api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert status["waiting_on_holds"] == [
        {"hold_id": "H-1", "namespace": ns, "documents": 1, "turns": 0}
    ]
    assert api.live(held) and not api.live(own)
    assert _left(out["census"]) == {}

    _release(api, "H-1")
    assert _leg(org, ns) == 1
    assert not api.live(held)
    assert _rows(ch_client, "loom.documents", org, ns, held) == 0
    status = api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert "waiting_on_holds" not in status
    assert _left(_census(org, "user_id", user)) == {}


def _protect(org: str, ns: str, user: str, uris: list[str], monkeypatch: Any) -> None:
    """`user` protects the documents at `uris`, in this process: protection is a person's
    act on a server that requires sign-in, which these parts' server does not."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.knowledge.api.models_knowledge import KnowledgeUpdateMetadataInput
    from server.knowledge.app import document_rules
    from server.knowledge.app.writes import handle_knowledge_update_metadata
    from server.observability import invocation
    from server.operations.base import Role
    from server.settings import settings

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _s: True)

    async def fleet_at(_ch: Any, _migration: int) -> bool:
        return True

    monkeypatch.setattr(document_rules, "fleet_at", fleet_at)

    async def protect() -> None:
        before = current_auth()
        set_current_auth(
            AuthInfo(
                subject=user,
                org=org,
                namespaces=(ns,),
                roles=(Role.WRITER,),
                is_service_account=False,
            )
        )
        try:
            with invocation.http_call({}, "knowledge.update_metadata"):
                for uri in uris:
                    out = await handle_knowledge_update_metadata(
                        KnowledgeUpdateMetadataInput(
                            org=org, namespace=ns, source_uri=uri, protected=True
                        )
                    )
                    assert out.protected_by == f"human:{user}", out
        finally:
            set_current_auth(before)

    run(protect)


def _protected_docs(
    control_plane_url: str, mint_test_token: Any, monkeypatch: Any, prefix: str
) -> tuple[_Api, str, str, str, str]:
    """(admin, namespace, user, held, free): two documents the admin wrote and the user
    protected, the first under hold H-1."""
    org, tag = unique_org(prefix), uuid.uuid4().hex[:6]
    ns, user = f"ehp-{tag}", f"u-{tag}@acme.com"
    held, free = f"doc://held-{tag}.md", f"doc://free-{tag}.md"
    api = _admin(control_plane_url, mint_test_token, org, ns)
    api.add(held)
    api.add(free)
    _protect(org, ns, user, [held, free], monkeypatch)
    assert _place(api, held) == "H-1"
    return api, ns, user, held, free


def _protector(api: _Api, uri: str) -> str:
    got = api.ok("knowledge.get", source_uri=uri)
    assert got["found"] and not got.get("superseded"), got
    return str(got["protected_by"])


@pytest.mark.slow
def test_a_users_name_on_a_held_document_stays_until_the_hold_is_released(
    control_plane_url: str, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A user's erasure blanks who protected the documents others wrote. A held one keeps
    the user's name and waits with the erasure, the unheld one beside it loses the name,
    and the census passes; the release leg then blanks the name on the held one, which
    stays."""
    api, ns, user, held, free = _protected_docs(
        control_plane_url, mint_test_token, monkeypatch, "eraseheldp"
    )

    out = api.ok("erasure.request", scope_type="user_id", scope_value=user, requester="ops")
    assert out["status"] == "completed", out
    status = api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert status["waiting_on_holds"] == [
        {"hold_id": "H-1", "namespace": ns, "documents": 1, "turns": 0}
    ]
    assert _protector(api, held) == f"human:{user}"
    assert _protector(api, free) == "<erased>"
    assert _left(out["census"]) == {}

    _release(api, "H-1")
    assert _leg(api.org, ns) == 1
    assert _protector(api, held) == "<erased>"
    assert "waiting_on_holds" not in api.ok("erasure.status", erasure_id=out["erasure_id"])
    assert _left(_census(api.org, "user_id", user)) == {}


@pytest.mark.slow
def test_a_users_document_step_in_pages_blanks_the_name_on_unheld_documents_only(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Where the held documents do not fit one filter, a user's document step runs outside
    the held namespaces and then over pages of their erasable documents: in a held
    namespace the unheld document loses the user's name, the held one keeps it, and the
    documents' census counts nothing of the user. In this process, so ClickHouse only:
    under the Postgres authority the saga first waits out the copiers."""
    from server.core import pg

    if pg.enabled():
        pytest.skip("the step runs here without the saga's wait for the copiers")
    from server.erasure.app import saga_steps
    from server.erasure.store import census, steps_held

    api, _ns, user, held, free = _protected_docs(
        control_plane_url, mint_test_token, monkeypatch, "eraseheldpg"
    )
    monkeypatch.setattr(steps_held, "exclusion", lambda _held: None)

    def step() -> Any:
        return saga_steps.beside_holds(
            api.org,
            "user_id",
            user,
            lambda: saga_steps._step_delete_documents_by_user(api.org, user),
            user_id=user,
        )

    run(step)
    assert _protector(api, held) == f"human:{user}"
    assert _protector(api, free) == "<erased>"
    residue = run(lambda: census.table_residue(api.org, "user", user, spellings=[user]))
    assert residue["loom.documents"] == 0
    names = ch_client.query(
        "SELECT DISTINCT source_uri FROM loom.documents WHERE org = {o:String}"
        " AND protected_by = {p:String}",
        parameters={"o": api.org, "p": f"human:{user}"},
    ).result_rows
    assert names == [(held,)]


def test_an_unreadable_hold_refuses_the_erasure_with_nothing_recorded(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    org, tag = unique_org("eraseunread"), uuid.uuid4().hex[:6]
    ns = f"ehr-{tag}"
    uri = f"doc://kept-{tag}.md"
    api = _admin(control_plane_url, mint_test_token, org, ns)
    api.add(uri)
    _seed_unreadable(ch_client, org, ns)

    r = api.call(
        "erasure.request", scope_type="namespace", scope_value=ns, requester="ops@acme.com"
    )
    assert r.status_code == 503, r.text[:400]
    assert r.json()["detail"]["code"] == "HOLDS_UNREADABLE"
    assert ch_client.query(
        "SELECT count() FROM loom.erasure_requests WHERE org = {o:String}",
        parameters={"o": org},
    ).result_rows == [(0,)]
    assert api.live(uri)
