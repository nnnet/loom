"""knowledge.citations.check against a live server: a quote of a live document is found,
an altered one is not, and every state in which the check cannot compare text (an edited,
deleted, unreadable or unnumbered document) answers `unchecked` with its reason.

A reference is built the way a client builds one: from a `knowledge.search` hit, or from
the `recheck` token and `text_sha256` an earlier `found` answer returned.

Skips without LOOM_BASE_URL; the tests that seed or read rows need LOOM_CH_HOST too.
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.knowledge.api.models_query import MAX_LIST_BYTES
from server.knowledge.domain.citations import compared_text, text_sha256
from tests import end_user_issuer
from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

OP = "knowledge.citations.check"
NOT_THERE = {
    "verdict": "not_in_cited_revision",
    "reason": "",
    "recheck": "",
    "text_sha256": "",
    "discussion": None,
}


def _unchecked(reason: str) -> dict[str, Any]:
    return {
        "verdict": "unchecked",
        "reason": reason,
        "recheck": "",
        "text_sha256": "",
        "discussion": None,
    }


def _nonce() -> str:
    return f"zqcite{uuid.uuid4().hex[:10]}"


def _cite(key: str, quote: str, *, namespace: str = "", **ref: Any) -> dict[str, Any]:
    """A citation that sends the quote; `ref` carries `version`, `sha256` or both."""
    named = {"namespace": namespace} if namespace else {}
    return {"ref": {**named, "key": key, **ref}, "quote": quote}


def _again(key: str, found: dict[str, Any], **ref: Any) -> dict[str, Any]:
    """The second mode: the token and the text hash of a `found` answer, and no quote."""
    return {"ref": {"key": key, "sha256": found["text_sha256"], **ref}, "recheck": found["recheck"]}


@dataclass
class Kb:
    """One namespace of a fresh org and a writer token for every namespace of it."""

    base: str
    org: str
    ns: str
    token: str

    def post(
        self, op: str, body: dict[str, Any], *, token: str = "", namespace: str = ""
    ) -> httpx.Response:
        return httpx.post(
            f"{self.base}/v1/{op}",
            json={"org": self.org, "namespace": namespace or self.ns, **body},
            headers={"Authorization": f"Bearer {token or self.token}"},
            timeout=60,
        )

    def ok(self, op: str, body: dict[str, Any], **kw: str) -> dict[str, Any]:
        r = self.post(op, body, **kw)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text}"
        return r.json()

    def add(self, content: str, uri: str = "", **kw: str) -> str:
        uri = uri or f"runbooks/{uuid.uuid4().hex[:8]}.md"
        self.ok("knowledge.add", {"source_uri": uri, "content": content, "title": "Runbook"}, **kw)
        return uri

    def revision(self, uri: str) -> int:
        got = self.ok("knowledge.get", {"source_uri": uri})
        assert got["found"], got
        return int(got["revision"])

    def check(self, *citations: dict[str, Any], **kw: str) -> list[dict[str, Any]]:
        return self.ok(OP, {"citations": list(citations)}, **kw)["citations"]


@pytest.fixture
def kb(control_plane_url: str, mint_test_token: Any) -> Kb:
    org = unique_org("cite")
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer"], subject="cite-writer")
    return Kb(control_plane_url, org, f"kb-{uuid.uuid4().hex[:8]}", token)


def _hit(kb: Kb, query: str, uri: str, **body: Any) -> dict[str, Any]:
    """The first `knowledge.search` hit of `uri` for `query`."""

    def _found() -> dict[str, Any] | None:
        hits = kb.ok("knowledge.search", {"query": query, "top_k": 10, **body})["results"]
        return next((h for h in hits if h["source_uri"] == uri), None)

    return wait_until(_found, description=f"a hit of {uri}")


def _runbook(nonce: str) -> str:
    return (
        f"Retention runbook for {nonce}.\n\n"
        f"The sweep keeps every pinned row of {nonce}.\n"
        "It drops   nothing else until the window closes.\n"
    )


def test_a_search_hit_is_cited_checked_and_checked_again(kb: Kb) -> None:
    """One true citation and one altered one, the counts beside them, and the second
    check that needs no quote."""
    nonce = _nonce()
    text = _runbook(nonce)
    uri = kb.add(text)
    hit = _hit(kb, f"pinned row {nonce}", uri)
    # The reference is the hit's own fields; the quote is the hit's own words.
    ref = {"namespace": hit["namespace"], "key": hit["source_uri"], "version": hit["revision"]}
    quote = f"keeps every pinned row of {nonce}"
    assert quote in hit["content"]
    # Whitespace is not part of the match: the document breaks the line and pads here.
    respaced = f"pinned row of {nonce}. It drops nothing else"
    assert respaced not in text
    out = kb.ok(
        OP,
        {
            "citations": [
                {"ref": ref, "quote": quote},
                {"ref": ref, "quote": quote.replace("pinned", "locked")},
                {"ref": ref, "quote": respaced},
            ]
        },
    )
    found, altered, across_lines = out["citations"]
    assert (found["verdict"], found["reason"]) == ("found", "")
    assert altered == NOT_THERE
    assert across_lines["verdict"] == "found"
    assert out["verdict_counts"] == {"found": 2, "not_in_cited_revision": 1, "unchecked": 0}
    assert out["reason_counts"] == {}
    assert "not that they support the claim" in out["note"]
    # The answer names a place in the text and the text's hash, and holds no text.
    assert nonce not in json.dumps(out)
    compared = compared_text(text)
    start, length, _sha = found["recheck"].split(":")
    assert compared[int(start) : int(start) + int(length)] == quote
    assert found["text_sha256"] == across_lines["text_sha256"] == text_sha256(compared)

    assert kb.check(_again(uri, found)) == [found]
    # A token for other words of the same text does not hold.
    moved = f"{int(start) + 1}:{length}:{_sha}"
    assert kb.check({"ref": {"key": uri, "version": 1}, "recheck": moved}) == [NOT_THERE]


def test_a_quote_across_a_chunk_boundary_is_found(kb: Kb) -> None:
    """The match is made on the document, not on the chunk a hit came from."""
    nonce = _nonce()
    text = "\n".join(
        f"Step {i} of {nonce}: turn valve {i * 7} a quarter and wait." for i in range(120)
    )
    uri = f"runbooks/{uuid.uuid4().hex[:8]}.md"
    added = kb.ok("knowledge.add", {"source_uri": uri, "content": text})
    assert added["chunks_created"] >= 2
    # Whole lines: a quote matches on whole words at its edges.
    quote = text[text.index("Step 2 of") : text.index("\nStep 32 of")]
    _hit(kb, f"turn valve {nonce}", uri)
    hits = kb.ok(
        "knowledge.search",
        {"query": f"turn valve {nonce}", "top_k": 20, "collapse_sections": False},
    )["results"]
    assert all(len(h["content"]) < len(quote) for h in hits if h["source_uri"] == uri)
    [answer] = kb.check(_cite(uri, quote, version=1))
    assert answer["verdict"] == "found"


def test_a_quote_matches_on_whole_words_and_keeps_superscripts(kb: Kb) -> None:
    """The words of a quote that starts or ends inside a longer word of the document are
    not in it, which the answer's reason says, and a superscript is not the digit it is
    drawn from."""
    nonce = _nonce()
    text = (
        f"Notes for {nonce}. Deletes are unsupported in inactive namespaces.\n"
        "The table holds 10⁶ rows per shard, the ﬁrst shard included.\n"
    )
    uri = kb.add(text)
    quotes = {
        "unsupported in inactive namespaces": ("found", ""),
        # The characters are there, inside `unsupported` and before the last `s`.
        "supported in inactive namespaces": ("not_in_cited_revision", "partial_word"),
        "unsupported in inactive namespace": ("not_in_cited_revision", "partial_word"),
        # The characters are not there at all.
        "unsupported in active namespaces": ("not_in_cited_revision", ""),
        "holds 10⁶ rows per shard": ("found", ""),
        "holds 106 rows per shard": ("not_in_cited_revision", ""),
        # A ligature is a compatibility form of its letters: it is folded.
        "the first shard included": ("found", ""),
    }
    out = kb.ok(OP, {"citations": [_cite(uri, quote, version=1) for quote in quotes]})
    assert [(a["verdict"], a["reason"]) for a in out["citations"]] == list(quotes.values())
    assert out["verdict_counts"] == {"found": 3, "not_in_cited_revision": 4, "unchecked": 0}
    assert out["reason_counts"] == {"partial_word": 2}


def test_a_document_at_the_longest_address_a_statement_carries_is_cited(kb: Kb) -> None:
    """A document's address has no bound of its own where it is written or fetched: a
    reference's key is held to what one list parameter of a statement carries."""
    nonce = _nonce()
    longest = f"runbooks/{nonce}/".ljust(MAX_LIST_BYTES - 4, "k")
    kb.add(_runbook(nonce), uri=longest)
    quote = f"keeps every pinned row of {nonce}"
    at_bound, past_it = kb.check(
        _cite(longest, quote, version=1), _cite(longest + "k", quote, version=1)
    )
    assert at_bound["verdict"] == "found"
    assert past_it == _unchecked("over_budget")
    refused = kb.post(OP, {"citations": [_cite("k" * (MAX_LIST_BYTES + 1), quote, version=1)]})
    assert refused.status_code == 422, refused.text


def test_edit_supersedes_in_both_modes(kb: Kb) -> None:
    """The document's text was edited after the citation was made: the check compares
    nothing, whether it is sent the quote or the token."""
    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))
    assert first["verdict"] == "found"

    edited = _runbook(nonce).replace("every pinned row", "only the rows on hold")
    kb.ok("knowledge.upsert", {"source_uri": uri, "content": edited, "title": "Runbook"})
    assert kb.revision(uri) == 2
    answers = kb.check(
        _cite(uri, quote, version=1),
        _again(uri, first),
        _again(uri, first, version=1),
        {"ref": {"key": uri, "version": 1}, "recheck": first["recheck"]},
    )
    assert answers == [_unchecked("superseded")] * 4
    # The live revision is compared on its own text.
    kept, gone = kb.check(
        _cite(uri, "nothing else until the window closes", version=2),
        _cite(uri, quote, version=2),
    )
    assert kept["verdict"] == "found"
    assert gone == NOT_THERE


def test_hash_reference_is_found_after_rechunk(kb: Kb) -> None:
    """`loom rechunk` writes each document's stored text again through
    `knowledge.upsert`: the revision moves and the text does not."""
    nonce = _nonce()
    text = _runbook(nonce)
    uri = kb.add(text)
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))
    kb.ok("knowledge.upsert", {"source_uri": uri, "content": text, "title": "Runbook"})
    assert kb.revision(uri) == 2
    by_token, by_quote, with_old_revision = kb.check(
        _again(uri, first),
        _cite(uri, quote, sha256=first["text_sha256"]),
        _again(uri, first, version=1),
    )
    assert by_token == by_quote == with_old_revision == first


def test_revision_reference_is_superseded_after_rechunk(kb: Kb) -> None:
    nonce = _nonce()
    text = _runbook(nonce)
    uri = kb.add(text)
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))
    kb.ok("knowledge.upsert", {"source_uri": uri, "content": text, "title": "Runbook"})
    by_quote, by_token = kb.check(
        _cite(uri, quote, version=1),
        {"ref": {"key": uri, "version": 1}, "recheck": first["recheck"]},
    )
    assert by_quote == by_token == _unchecked("superseded")
    # Taken again from the live document, the same reference is found.
    [live] = kb.check(_cite(uri, quote, version=kb.revision(uri)))
    assert live == first


def test_hash_reference_is_found_after_reindex_and_title_edit(kb: Kb) -> None:
    """A title edit keeps the revision; a reindex gives a new one. Neither changes the
    text, so the text hash is the same after both."""
    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))

    kb.ok("knowledge.update_metadata", {"source_uri": uri, "title": "Retention rules"})
    assert kb.revision(uri) == 1
    assert kb.check(_cite(uri, quote, version=1), _again(uri, first)) == [first, first]

    out = kb.ok(
        "knowledge.update_metadata",
        {"source_uri": uri, "title": "Retention rules, again", "reindex": True},
    )
    assert out["chunks_reindexed"] >= 1
    assert kb.revision(uri) == 2
    by_hash, by_revision = kb.check(_again(uri, first), _cite(uri, quote, version=1))
    assert by_hash == first
    assert by_revision == _unchecked("superseded")


def test_same_text_written_again(kb: Kb) -> None:
    """A client that sends unchanged text again publishes a new revision of it."""
    nonce = _nonce()
    text = _runbook(nonce)
    uri = kb.add(text)
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))
    kb.add(text, uri=uri)
    assert kb.revision(uri) == 2
    by_hash, by_revision = kb.check(_again(uri, first), _cite(uri, quote, version=1))
    assert by_hash == first
    assert by_revision == _unchecked("superseded")


def test_deleted_is_missing_then_found_after_restore(kb: Kb) -> None:
    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    quote = f"keeps every pinned row of {nonce}"
    [first] = kb.check(_cite(uri, quote, version=1))

    assert kb.ok("knowledge.delete", {"source_uri": uri})["deleted"] is True
    gone = kb.check(_cite(uri, quote, version=1), _again(uri, first))
    assert gone == [_unchecked("missing")] * 2

    restored = kb.ok("knowledge.restore", {"source_uri": uri})
    assert (restored["restored"], restored["revision"]) == (True, 1)
    assert kb.check(_cite(uri, quote, version=1), _again(uri, first)) == [first, first]


def test_hit_of_older_revision_is_superseded(kb: Kb) -> None:
    """A reference built from a hit names the revision the hit was read from; once a later
    `knowledge.add` at the address replaces that text, the reference answers superseded."""
    old = _nonce()
    uri = kb.add(f"The first text names {old} only once, in this sentence.")
    hit = _hit(kb, old, uri, search_mode="lexical")
    assert hit["revision"] == 1
    kb.add("The second text names nothing that the first one did.", uri=uri)
    assert kb.revision(uri) == 2
    [answer] = kb.check(
        _cite(hit["source_uri"], f"The first text names {old}", version=hit["revision"])
    )
    assert answer == _unchecked("superseded")


def test_mixed_namespaces_answer_per_citation_not_403(kb: Kb, mint_test_token: Any) -> None:
    """A citation into a namespace the caller cannot read answers for itself; the
    request is refused only when its own namespace is not the caller's to read."""
    nonce, secret = _nonce(), _nonce()
    vault = f"vault-{uuid.uuid4().hex[:8]}"
    uri = kb.add(_runbook(nonce))
    theirs = kb.add(f"The vault holds the rotation phrase {secret} and its date.", namespace=vault)
    reader = mint_test_token(org=kb.org, namespaces=[kb.ns], roles=["viewer"], subject="reader")
    mine = _cite(uri, f"keeps every pinned row of {nonce}", version=1)
    out = kb.ok(
        OP,
        {
            "citations": [
                mine,
                _cite(theirs, f"the rotation phrase {secret}", namespace=vault, version=1),
                # The answer is the same whether the key exists there or not.
                _cite("no/such/doc", f"the rotation phrase {secret}", namespace=vault, version=1),
                mine,
            ]
        },
        token=reader,
    )
    first, unread, unread_absent, last = out["citations"]
    assert first["verdict"] == last["verdict"] == "found"
    assert unread == unread_absent == _unchecked("unreadable")
    assert out["verdict_counts"] == {"found": 2, "not_in_cited_revision": 0, "unchecked": 2}
    assert out["reason_counts"] == {"unreadable": 2}
    assert secret not in json.dumps(out)

    refused = kb.post(OP, {"citations": [mine]}, token=reader, namespace=vault)
    assert refused.status_code == 403
    assert secret not in refused.text


def test_personal_alias_is_unreadable_without_an_end_user(kb: Kb) -> None:
    """`@me` names an end user's personal collection: a service account has none."""
    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    quote = f"keeps every pinned row of {nonce}"
    aliased, own = kb.check(
        _cite(uri, quote, namespace="@me", version=1), _cite(uri, quote, version=1)
    )
    assert aliased == _unchecked("unreadable")
    assert own["verdict"] == "found"


def test_personal_alias_resolves_for_an_end_user(control_plane_url: str) -> None:
    if not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    from server.core.principals import personal_name

    org = unique_org("cite-me")

    def as_user(user: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = httpx.post(
            f"{control_plane_url}/v1/{op}",
            json={"org": org, "namespace": "@me", **body},
            headers={"Authorization": f"Bearer {end_user_issuer.mint(org, user)}"},
            timeout=60,
        )
        assert r.status_code == 200, f"{op} as {user}: {r.status_code} {r.text}"
        return r.json()

    nonce = _nonce()
    uri = "notes/plan.md"
    as_user("alice", "knowledge.upsert", {"source_uri": uri, "content": _runbook(nonce)})
    quote = f"keeps every pinned row of {nonce}"
    alices = personal_name(org, "user:alice")
    cited = [
        _cite(uri, quote, version=1),
        _cite(uri, quote, namespace="@me", version=1),
        _cite(uri, quote, namespace=alices, version=1),
    ]
    own = as_user("alice", OP, {"citations": cited})
    assert [a["verdict"] for a in own["citations"]] == ["found"] * 3

    # Bob's `@me` is his own collection, which holds no such document; Alice's is hers.
    bobs = as_user("bob", OP, {"citations": cited})
    assert bobs["citations"] == [
        _unchecked("missing"),
        _unchecked("missing"),
        _unchecked("unreadable"),
    ]
    assert nonce not in json.dumps(bobs)


def test_ordinary_document_only_at_a_shared_address(kb: Kb, ch_client: Any) -> None:
    """A connected source keeps its copy of a file in a mirror, under the file's address
    and the source's id. The check reads the namespace's own document at that address
    and never the copy: a passage of a connected source answers `missing`."""
    from server.core.naming import new_mirror_name
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, mirror_uri, source_id_tag

    mirror, source_id = new_mirror_name(), f"sid{uuid.uuid4().hex[:6]}"
    shared = f"https://docs.example.com/document/d/{uuid.uuid4().hex[:8]}/edit"
    copy_only = f"https://docs.example.com/document/d/{uuid.uuid4().hex[:8]}/edit"
    copied = _nonce()
    copy_text = f"The copy of the connected source names {copied} in this one sentence."
    ch_client.insert(
        "loom.documents",
        [
            [
                kb.org,
                mirror,
                mirror_uri(address, source_id),
                copy_text,
                hashlib.sha256(copy_text.encode()).hexdigest(),
                [source_id_tag(source_id)],
                time.time_ns(),
                1,
                SYNC_WORKER_ACTOR,
            ]
            for address in (shared, copy_only)
        ],
        column_names=[
            "org",
            "namespace",
            "source_uri",
            "content",
            "content_sha256",
            "tags",
            "version",
            "revision",
            "actor",
        ],
    )
    nonce = _nonce()
    kb.add(_runbook(nonce), uri=shared)
    copy_quote = f"connected source names {copied}"
    out = kb.ok(
        OP,
        {
            "citations": [
                _cite(shared, f"keeps every pinned row of {nonce}", version=1),
                _cite(shared, copy_quote, version=1),
                _cite(copy_only, copy_quote, version=1),
                _cite(mirror_uri(shared, source_id), copy_quote, version=1),
                _cite(mirror_uri(shared, source_id), copy_quote, namespace=mirror, version=1),
            ]
        },
    )
    own, copys_words, no_document, copys_key, in_mirror = out["citations"]
    assert own["verdict"] == "found"
    assert copys_words == NOT_THERE  # compared with the namespace's document, not the copy
    assert no_document == copys_key == in_mirror == _unchecked("missing")
    assert copied not in json.dumps(out)


def test_revision_zero_document_gets_a_number_when_written_again(kb: Kb, ch_client: Any) -> None:
    """A live document whose own revision is 0 has no revision to cite. A reference that
    carries the text hash is still compared, and the next write numbers the document."""
    nonce = _nonce()
    text = _runbook(nonce)
    uri = f"runbooks/{uuid.uuid4().hex[:8]}.md"
    ch_client.insert(
        "loom.documents",
        [[kb.org, kb.ns, uri, text, hashlib.sha256(text.encode()).hexdigest(), time.time_ns(), 0]],
        column_names=[
            "org",
            "namespace",
            "source_uri",
            "content",
            "content_sha256",
            "version",
            "revision",
        ],
    )
    assert kb.revision(uri) == 0
    quote = f"keeps every pinned row of {nonce}"
    text_hash = text_sha256(compared_text(text))
    unnumbered, by_hash = kb.check(
        _cite(uri, quote, version=0), _cite(uri, quote, sha256=text_hash)
    )
    assert unnumbered == _unchecked("revision_not_recorded")
    assert (by_hash["verdict"], by_hash["text_sha256"]) == ("found", text_hash)

    kb.ok("knowledge.upsert", {"source_uri": uri, "content": text})
    assert kb.revision(uri) == 1
    [numbered] = kb.check(_cite(uri, quote, version=1))
    assert numbered == by_hash


# Every table with a `request_id` column but the ledger itself.
_OTHER_REQUEST_TABLES = (
    "agent_events_private",
    "audit_log",
    "events",
    "memory_exposures",
    "memory_webhook_outbox",
    "policy_decisions",
    # The check's answer carries a verdict and no part of a document: no read receipt.
    "read_receipts",
)


def test_check_leaves_no_row_but_the_ledger(kb: Kb, ch_client: Any) -> None:
    """The request's `loom.agent_events` row carries the counts and a digest of the
    citations. Nothing else is written, in a namespace that consents to the most capture."""
    kb.ok("namespace.register", {"owner_email": "cite@example.com", "capture_generation_io": True})
    assert kb.ok("namespace.get", {})["capture_generation_io"] is True
    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    quote = f"keeps every pinned row of {nonce}"

    def _stored() -> list[tuple[int, int]]:
        return ch_client.query(
            "SELECT (SELECT count() FROM loom.documents WHERE org = {org:String}),"
            " (SELECT count() FROM loom.chunks WHERE org = {org:String})",
            parameters={"org": kb.org},
        ).result_rows

    before = _stored()
    r = kb.post(
        OP,
        {
            "citations": [
                _cite(uri, quote, version=1),
                _cite(uri, quote.replace("pinned", "locked"), version=1),
                _cite("no/such/document", quote, version=1),
                _cite(uri, quote),
            ]
        },
    )
    assert r.status_code == 200, r.text
    request_id = r.headers["X-Request-Id"]

    def _ledger() -> list[tuple[Any, ...]]:
        return ch_client.query(
            "SELECT operation, success, args FROM loom.agent_events"
            " WHERE org = {org:String} AND request_id = {rid:String}",
            parameters={"org": kb.org, "rid": request_id},
        ).result_rows

    [(operation, success, args)] = wait_until(_ledger, description="the check's ledger row")
    assert (operation, success) == (OP, True)
    assert args["out_verdict_counts"] == "unchecked=2,found=1,not_in_cited_revision=1"
    assert args["out_reason_counts"] == "missing=1,revision_not_recorded=1"
    # The quotes are digested: the row holds their hash and length, not their words.
    assert nonce not in json.dumps(args)
    assert not any("pinned row" in value for value in args.values())
    assert args["citations"].startswith("sha256:")

    # A receipt is written behind its answer, through a queue: a read made after the check
    # has its receipt, so one of the check would have been written by now.
    read = kb.post("knowledge.get", {"source_uri": uri})
    assert read.status_code == 200 and read.json()["found"], read.text

    def _receipts() -> int:
        return ch_client.query(
            "SELECT count() FROM loom.read_receipts"
            " WHERE org = {org:String} AND request_id = {rid:String}",
            parameters={"org": kb.org, "rid": read.headers["X-Request-Id"]},
        ).result_rows[0][0]

    wait_until(_receipts, description="the receipt of the read made after the check")
    for table in _OTHER_REQUEST_TABLES:
        rows = ch_client.query(
            f"SELECT count() FROM loom.{table} WHERE request_id = {{rid:String}}",
            parameters={"rid": request_id},
        ).result_rows
        assert rows[0][0] == 0, f"loom.{table} holds a row of the check"
    # No audit row of the org holds the quoted words either, and no document changed.
    quoted = ch_client.query(
        "SELECT count() FROM loom.audit_log WHERE org = {org:String}"
        " AND position(subject, {nonce:String}) > 0",
        parameters={"org": kb.org, "nonce": nonce},
    ).result_rows
    assert quoted[0][0] == 0
    assert _stored() == before


def test_a_citation_with_both_or_neither_mode_is_refused(kb: Kb, mint_test_token: Any) -> None:
    """The rule is the handler's, so it is told only to a caller the namespace gate let
    in: one the gate refuses gets the gate's answer for the same body."""
    token = f"0:12:{'0' * 64}"
    reader = mint_test_token(org=kb.org, namespaces=[kb.ns], roles=["viewer"], subject="reader")
    elsewhere = f"vault-{uuid.uuid4().hex[:8]}"
    for citation in (
        {"ref": {"key": "a", "version": 1}},
        {"ref": {"key": "a", "version": 1}, "quote": "twelve chars", "recheck": token},
    ):
        r = kb.post(OP, {"citations": [citation]})
        assert r.status_code == 422, r.text
        assert "citations[0]" in r.text and "exactly one of them" in r.text
        refused = kb.post(OP, {"citations": [citation]}, token=reader, namespace=elsewhere)
        assert refused.status_code == 403, refused.text
        assert "exactly one of them" not in refused.text
    # The names a search hit uses for the reference's fields get a correction.
    r = kb.post(OP, {"citations": [{"ref": {"source_uri": "a", "revision": 1}, "quote": "x" * 12}]})
    assert r.status_code == 422
    assert "`source_uri` as `key`" in r.text


def test_a_citation_with_both_or_neither_mode_is_refused_over_mcp(kb: Kb) -> None:
    """Through `loom_op` the same rule is a tool result marked as an error, which carries
    the status and the sentence that names the citation, and not a JSON-RPC error."""
    token = f"0:12:{'0' * 64}"
    for n, citation in enumerate(
        (
            {"ref": {"key": "a", "version": 1}},
            {"ref": {"key": "a", "version": 1}, "quote": "twelve chars", "recheck": token},
        )
    ):
        # The refused citation is the second: the first is one the handler takes.
        citations = [_cite("a", "twelve chars", version=1), citation]
        arguments = {"org": kb.org, "namespace": kb.ns, "citations": citations}
        call = {
            "jsonrpc": "2.0",
            "id": n + 1,
            "method": "tools/call",
            "params": {"name": "loom_op", "arguments": {"op": OP, "arguments": arguments}},
        }
        answered = httpx.post(
            f"{kb.base}/mcp",
            json=call,
            headers={"Authorization": f"Bearer {kb.token}", "Accept": "application/json"},
            timeout=60,
        )
        assert answered.status_code == 200, answered.text[:400]
        assert "error" not in answered.json(), answered.text[:400]
        result = answered.json()["result"]
        assert result["isError"] is True, result
        refusal = result["structuredContent"]
        assert refusal["status"] == 422, refusal
        assert "citations[1]" in refusal["message"], refusal
        assert "exactly one of them" in refusal["message"], refusal


@pytest.mark.asyncio
async def test_the_generated_client_serves_the_op(kb: Kb) -> None:
    from loom import Agent

    nonce = _nonce()
    uri = kb.add(_runbook(nonce))
    async with Agent(
        org=kb.org, namespace=kb.ns, agent="w", base_url=kb.base, api_key=kb.token
    ) as a:
        out = await a.client.knowledge.citations_check(
            {
                "citations": [
                    {
                        "ref": {"key": uri, "version": 1},
                        "quote": f"keeps every pinned row of {nonce}",
                    }
                ]
            }
        )
    assert out["verdict_counts"] == {"found": 1, "not_in_cited_revision": 0, "unchecked": 0}
    assert out["citations"][0]["verdict"] == "found"
