"""`loom.chunk_terms` on a real ClickHouse: the view writes a chunk's postings inside its
insert, a retry completes a view write that failed, a refused view write fails the
insert, a write that deletes its own versions deletes their postings, an erasure in
either scope leaves no posting, keeps the chunk rows of term rows its delete
left and leaves no term row of a chunk written during it, and a version written again
under another embedding model, or retired and restored, keeps its postings.

A defect these fail on: an insert into loom.chunks that leaves the view setting to the
server's profile, a retry that writes a posting twice, a delete of postings the
release refuses, an erasure step that leaves a user's or a namespace's postings or
reaches a neighbour's, one that deletes a chunk row while a term row of its chunk is
stored, and a delete or a restore that changes the postings of a version it did not
remove.

Each test writes an org of its own, which the session purge removes. Skips without
LOOM_CH_HOST; the restore case also needs LOOM_BASE_URL.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from server.core.ch import CHClient
from server.core.ch_errors import error_code
from server.erasure.app.saga_steps import NAMESPACE_STEPS, USER_STEPS
from server.erasure.store import census, mutations, steps_memory
from server.knowledge.domain.chunk_terms import version_id_sql
from server.knowledge.store import chunks as chunks_repo
from tests.integration._resources import past_rate_limit_sync, unique_org

pytestmark = [pytest.mark.oldest_clickhouse, pytest.mark.usefixtures("ch_target_required")]

DIM = 3072
MODEL = "fake-ngram-fixture"
# The newest level at which the server's default for the view setting is 0.
LEVEL_WITH_THE_SETTING_OFF = "26.1"
# ClickHouse's VIOLATED_CONSTRAINT.
VIOLATED_CONSTRAINT = 469


@pytest.fixture
async def ch() -> AsyncIterator[CHClient]:
    """The process's client, which the erasure steps reach on their own; under the
    Postgres authority the pool a step opened is closed with it."""
    from tests.integration import _in_process

    async with _in_process.stores() as client:
        yield client


def _rows(
    org: str,
    namespace: str,
    uri: str,
    texts: list[str],
    *,
    version: int = 1,
    user_id: str = "-",
    model: str = MODEL,
) -> list[chunks_repo.ChunkInsertRow]:
    """One document version's chunks as a write stores them: the product's row builder
    and fake embedder, under the title `Guide`."""
    from server.embedding.fake import FakeNGramEmbedder
    from server.knowledge.domain.chunking import Chunk, embedding_text

    embedder = FakeNGramEmbedder(dim=DIM)
    return chunks_repo.build_chunk_rows(
        org=org,
        namespace=namespace,
        source_uri=uri,
        title="Guide",
        chunks=[Chunk(idx=i, text=text) for i, text in enumerate(texts)],
        contexts=["Guide"] * len(texts),
        embeddings=[embedder._embed_raw(embedding_text("Guide", text)) for text in texts],
        tags=[],
        metadata="{}",
        doc_version=version,
        revision=1,
        doc_format="text",
        embedding_model=model,
        embedding_dim=DIM,
        now=datetime.now(UTC).replace(microsecond=0, tzinfo=None),
        author={"agent": "-", "user_id": user_id, "session_id": "-", "source_class": ""},
    )


# Every stored posting of an org, a term row named by the address, version and writer
# its chunk row holds. No FINAL: a row written twice reads as two.
_POSTINGS = """
    SELECT namespace, chunk_idx, term, term_count, doc_len, shared,
        max(source_uri) OVER chunk AS uri, max(doc_version) OVER chunk AS version,
        max(user_id) OVER chunk AS writer
    FROM loom.chunk_terms WHERE org = {org:String}
    WINDOW chunk AS (PARTITION BY namespace, version_id, chunk_idx)
    SETTINGS select_sequential_consistency = 1
"""

Posting = tuple[str, str, int, int, str, int]


async def _postings(ch: CHClient, org: str) -> Counter[Posting]:
    """(namespace, address, version, chunk, term, count) of the org's stored postings,
    each with how many times it is stored."""
    rows = await ch.query_all(_POSTINGS, params={"org": org})
    return Counter(
        (
            str(r["namespace"]),
            str(r["uri"]),
            int(r["version"]),
            int(r["chunk_idx"]),
            str(r["term"]),
            int(r["term_count"]),
        )
        for r in rows
    )


def _expected(namespace: str, uri: str, version: int, texts: list[str]) -> Counter[Posting]:
    """The postings `_rows` of these texts leave: the title's word, each text's words of
    three bytes or more with their counts, and the chunk row."""
    out: Counter[Posting] = Counter()
    for idx, text in enumerate(texts):
        words = Counter(["guide", *text.lower().split()])
        out[(namespace, uri, version, idx, "", 0)] = 1
        for word, count in words.items():
            if len(word.encode()) >= 3:
                out[(namespace, uri, version, idx, word, count)] = 1
    return out


async def _chunks(ch: CHClient, org: str) -> int:
    row = await ch.query_one(
        "SELECT count() AS n FROM loom.chunks WHERE org = {org:String}"
        " SETTINGS select_sequential_consistency = 1",
        params={"org": org},
    )
    assert row is not None
    return int(row["n"])


def _one_batch(ch: CHClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """Make `ch`'s chunk inserts attempts of one batch on a profile whose default for
    the view setting is 0: each names the same deduplication token, as the retries of
    one insert do, and the `compatibility` level before the default became 1. A setting
    the statement names itself wins over the level."""
    token = uuid.uuid4().hex
    send = ch.insert

    async def insert(
        table: str, rows: list[dict[str, Any]], settings: Any = None, **kw: Any
    ) -> None:
        if table == "loom.chunks":
            settings = {
                **(settings or {}),
                "insert_deduplication_token": token,
                "compatibility": LEVEL_WITH_THE_SETTING_OFF,
            }
        await send(table, rows, settings, **kw)

    monkeypatch.setattr(ch, "insert", insert)


class _Refusal:
    """A constraint on loom.chunk_terms that refuses the rows of one org, so a view
    write of that org fails after the chunk part is committed. Other orgs' writes
    pass it."""

    def __init__(self, ch: CHClient, org: str) -> None:
        self.ch = ch
        # A constraint binds no parameter; the org is the test's own name.
        self.name = f"chunk_terms_refusal_{uuid.uuid4().hex[:12]}"
        self.check = f"org != '{org}'"

    async def __aenter__(self) -> None:
        await self.ch.execute(
            f"ALTER TABLE loom.chunk_terms ADD CONSTRAINT {self.name} CHECK {self.check}"
        )

    async def __aexit__(self, *exc: object) -> None:
        await self.ch.execute(f"ALTER TABLE loom.chunk_terms DROP CONSTRAINT IF EXISTS {self.name}")


TEXTS = ["alpha beta alpha gamma", "delta epsilon of it"]


@pytest.mark.destructive
async def test_a_retried_insert_whose_view_write_failed_has_its_postings(
    ch: CHClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An attempt whose view write is refused leaves the chunks and no posting; its
    retries, dropped on loom.chunks as duplicates, write each posting once. Fails when
    `insert_chunks` does not pin the view setting: the postings table then deduplicates
    no retry, and each one stores every posting again."""
    org = unique_org("terms-retry")
    rows = _rows(org, "docs", "guide/setup", TEXTS)
    _one_batch(ch, monkeypatch)
    async with _Refusal(ch, org):
        with pytest.raises(Exception) as refused:  # the code is checked below
            await chunks_repo.insert_chunks(rows, ch=ch)
        assert error_code(refused.value) == VIOLATED_CONSTRAINT
        assert await _chunks(ch, org) == 2
        assert await _postings(ch, org) == Counter()
    for _ in range(2):
        assert await chunks_repo.insert_chunks(rows, ch=ch) == 2
    assert await _chunks(ch, org) == 2
    assert await _postings(ch, org) == _expected("docs", "guide/setup", 1, TEXTS)


@pytest.mark.destructive
async def test_a_refused_view_write_fails_the_chunk_insert(ch: CHClient) -> None:
    """Both statements that insert into loom.chunks, the typed insert and a move's copy,
    raise the view's refusal to their caller, and a copy the view accepts has postings
    under its own namespace and version. Fails when either swallows a failed view write
    (a document would be stored without postings and nothing would say so), or when a
    copy's chunks get no postings or the source's."""
    org, blocked = unique_org("terms-refused"), unique_org("terms-refused-blocked")
    stored = _rows(org, "docs", "guide/setup", TEXTS, version=5)
    assert await chunks_repo.insert_chunks(stored, ch=ch) == 2

    async def copy(to_version: int) -> bool:
        return await chunks_repo.copy_revision(
            org,
            "docs",
            "guide/setup",
            revision=1,
            upto_version=5,
            to_namespace="moved",
            to_version=to_version,
            to_revision=1,
            stamp=(0, 0, 0),
            ch=ch,
        )

    async with _Refusal(ch, org):
        with pytest.raises(Exception) as refused:  # the code is checked below
            await copy(9)
        assert error_code(refused.value) == VIOLATED_CONSTRAINT
    async with _Refusal(ch, blocked):
        with pytest.raises(Exception) as refused:  # the code is checked below
            await chunks_repo.insert_chunks(_rows(blocked, "docs", "guide/setup", TEXTS), ch=ch)
        assert error_code(refused.value) == VIOLATED_CONSTRAINT
        assert await _postings(ch, blocked) == Counter()
        # another org's write passes the same constraint
        assert await copy(10) is True
    # The refused copy's chunks, at version 9, have no posting: its caller was told.
    assert await _postings(ch, org) == (
        _expected("docs", "guide/setup", 5, TEXTS) + _expected("moved", "guide/setup", 10, TEXTS)
    )


async def _settled(ch: CHClient, org: str, expected: Counter[Posting]) -> Counter[Posting]:
    """The org's postings once they are `expected`, or as they are a minute on: the
    deletes of `delete_versions` are not waited for."""
    for _ in range(240):
        found = await _postings(ch, org)
        if found == expected:
            break
        await asyncio.sleep(0.25)
    return found


async def test_a_write_s_delete_of_its_versions_deletes_their_postings(ch: CHClient) -> None:
    """`chunks.delete_versions` removes the chunks and the postings of the versions it
    is given; another version of a document, another document, and the same address
    and version in another namespace keep theirs. Fails when the release refuses the
    delete of postings (the oldest one takes no id set computed inside the delete): the
    words, the address and the writer of a removed document would stay stored. Also
    fails when the delete reaches a version it was not given."""
    org = unique_org("terms-delete")
    written = [
        ("docs", "guide/setup", 1, TEXTS),
        ("docs", "guide/setup", 2, ["zeta eta"]),
        ("docs", "notes", 1, ["theta iota"]),
        ("docs", "kept", 1, ["kappa lambda"]),
        ("other", "guide/setup", 1, TEXTS),
    ]
    for namespace, uri, version, texts in written:
        await chunks_repo.insert_chunks(_rows(org, namespace, uri, texts, version=version), ch=ch)
    removed = [("guide/setup", 1), ("notes", 1)]
    kept: Counter[Posting] = Counter()
    for namespace, uri, version, texts in written:
        if namespace != "docs" or (uri, version) not in removed:
            kept += _expected(namespace, uri, version, texts)
    assert kept < await _postings(ch, org)

    await chunks_repo.delete_versions(org, "docs", removed, ch=ch)

    assert await _chunks(ch, org) == 4
    assert await _settled(ch, org, kept) == kept


async def _erase(steps: Any, org: str, value: Any) -> int:
    """The chunk step and the postings step of a saga, in its order; the rows the
    postings step answers."""
    by_name = dict(steps)
    await by_name["chunks.supersede"](org, value)
    return int(await by_name["chunk_terms.erase"](org, value))


@pytest.mark.destructive
async def test_a_user_erasure_leaves_no_posting(ch: CHClient) -> None:
    """The user's postings leave every namespace of the org, found by their chunk rows
    after the chunk step deleted the chunks; another user's, the shared ones and another
    org's stay, and the census counts none. Fails when the step leaves a posting of the
    user, reaches a neighbour's, or needs a row of loom.chunks the chunk step has
    deleted."""
    org, other_org = unique_org("terms-user"), unique_org("terms-user-other")
    mine = [
        ("team", "notes/alice", ["alpha private note", "second private note"]),
        ("alices", "notes/own", ["a note of my own"]),
    ]
    for namespace, uri, texts in mine:
        await chunks_repo.insert_chunks(_rows(org, namespace, uri, texts, user_id="alice"), ch=ch)
    await chunks_repo.insert_chunks(
        _rows(org, "team", "notes/bob", ["beta note"], user_id="bob"), ch=ch
    )
    await chunks_repo.insert_chunks(_rows(org, "team", "guide", ["shared guide"]), ch=ch)
    await chunks_repo.insert_chunks(
        _rows(other_org, "team", "notes/alice", ["alpha private note"], user_id="alice"), ch=ch
    )
    kept = _expected("team", "notes/bob", 1, ["beta note"])
    kept += _expected("team", "guide", 1, ["shared guide"])
    other = _expected("team", "notes/alice", 1, ["alpha private note"])
    assert kept < await _postings(ch, org)

    before = await census.table_residue(org, "user_id", "alice", ch=ch, spellings=["alice"])
    assert before["loom.chunk_terms"] == 3

    assert await _erase(USER_STEPS, org, "alice") == 3

    assert await _postings(ch, org) == kept
    assert await _postings(ch, other_org) == other
    after = await census.table_residue(org, "user_id", "alice", ch=ch, spellings=["alice"])
    assert (after["loom.chunk_terms"], after["loom.chunks"]) == (0, 0)
    # run again, as a resumed saga does: nothing in scope, nothing deleted
    assert await _erase(USER_STEPS, org, "alice") == 0
    assert await _postings(ch, org) == kept


class _TermDeleteLost:
    """The process's client, answering a delete of term rows without sending it while
    `lost`: what a mutation removed before it ran leaves behind."""

    def __init__(self, ch: CHClient) -> None:
        self._ch = ch
        self.lost = True

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ch, name)

    async def execute(self, sql: str, params: Any = None, **kw: Any) -> Any:
        if self.lost and "DELETE FROM loom.chunk_terms" in sql and "term != ''" in sql:
            return None
        return await self._ch.execute(sql, params, **kw)


@pytest.mark.destructive
async def test_a_user_erasure_keeps_the_chunk_rows_of_term_rows_its_delete_left(
    ch: CHClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step's delete of the user's term rows never shows up in system.mutations,
    which its wait takes for a mutation that finished. The step then deletes no chunk
    row, so every posting stays and the census counts the user's chunk rows and reopens
    the step. Once the delete applies, the next run removes both kinds and the census
    counts none. Fails when the step deletes the chunk rows of term rows it left: a term
    row carries no `user_id`, so the user's words would stay with no run of the step and
    no census able to find them."""
    org = unique_org("terms-left")
    await chunks_repo.insert_chunks(
        _rows(org, "team", "notes/alice", ["alpha private note", "second note"], user_id="alice"),
        ch=ch,
    )
    await chunks_repo.insert_chunks(
        _rows(org, "team", "notes/bob", ["beta note"], user_id="bob"), ch=ch
    )
    stored = await _postings(ch, org)
    kept = _expected("team", "notes/bob", 1, ["beta note"])
    assert kept < stored

    async def residue() -> int:
        found = await census.table_residue(org, "user_id", "alice", ch=ch, spellings=["alice"])
        return int(found["loom.chunk_terms"])

    lost = _TermDeleteLost(ch)
    with monkeypatch.context() as patched:
        await dict(USER_STEPS)["chunks.supersede"](org, "alice")
        # No mutation to see: the wait answers at its first poll, not after its grace.
        patched.setattr(mutations, "_MUTATION_FIRST_SEEN_GRACE_S", 0.0)
        assert await steps_memory.delete_chunk_terms_by_user(org, "alice", ch=lost) == 0  # type: ignore[arg-type]
    assert await _postings(ch, org) == stored
    assert await residue() == 2
    assert census.steps_to_reopen({"loom.chunk_terms": 2}, "user_id") == {"chunk_terms.erase"}

    lost.lost = False
    assert await steps_memory.delete_chunk_terms_by_user(org, "alice", ch=lost) == 2  # type: ignore[arg-type]
    assert await _postings(ch, org) == kept
    assert await residue() == 0


class _WrittenAgain:
    """The process's client, running `write` once right before the second delete of
    postings it is sent: a chunk written after the count of term rows."""

    def __init__(self, ch: CHClient, write: Callable[[], Awaitable[Any]]) -> None:
        self._ch = ch
        self._write: Callable[[], Awaitable[Any]] | None = write

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ch, name)

    @property
    def written(self) -> bool:
        return self._write is None

    async def execute(self, sql: str, params: Any = None, **kw: Any) -> Any:
        if self._write and "DELETE FROM loom.chunk_terms" in sql and "term != ''" not in sql:
            write, self._write = self._write, None
            await write()
        return await self._ch.execute(sql, params, **kw)


@pytest.mark.destructive
async def test_a_chunk_written_during_a_user_erasure_keeps_no_term_row_alone(
    ch: CHClient,
) -> None:
    """The user's chunk is written again after the step counted no term row left and
    before its second delete. The second delete is created after that write, so it
    reaches the write's part, and it names both kinds of row: no posting of the user is
    left and the census counts none. Fails when the second delete names chunk rows alone:
    it removes the chunk row of that write and leaves its words, which carry no
    `user_id`, where no run of the step and no census of the user finds them."""
    org = unique_org("terms-late")

    def alice(text: str) -> list[chunks_repo.ChunkInsertRow]:
        return _rows(org, "team", "notes/alice", [text], user_id="alice")

    await chunks_repo.insert_chunks(alice("alpha private note"), ch=ch)
    await chunks_repo.insert_chunks(
        _rows(org, "team", "notes/bob", ["beta note"], user_id="bob"), ch=ch
    )
    kept = _expected("team", "notes/bob", 1, ["beta note"])

    async def again() -> None:
        await chunks_repo.insert_chunks(alice("alpha private note again"), ch=ch)

    late = _WrittenAgain(ch, again)
    await dict(USER_STEPS)["chunks.supersede"](org, "alice")
    assert await steps_memory.delete_chunk_terms_by_user(org, "alice", ch=late) == 1  # type: ignore[arg-type]
    found = await census.table_residue(org, "user_id", "alice", ch=ch, spellings=["alice"])
    assert late.written
    assert await _postings(ch, org) == kept
    assert found["loom.chunk_terms"] == 0


@pytest.mark.destructive
async def test_a_namespace_erasure_leaves_no_posting(ch: CHClient) -> None:
    """The postings of every listed namespace leave; a namespace not listed and the
    same namespace in another org keep theirs, and the census counts none. Fails when
    the step leaves a posting of the scope or reaches outside it."""
    org, other_org = unique_org("terms-ns"), unique_org("terms-ns-other")
    for namespace in ("first", "second", "kept"):
        await chunks_repo.insert_chunks(
            _rows(org, namespace, "guide", ["alpha beta", "gamma delta"]), ch=ch
        )
    await chunks_repo.insert_chunks(_rows(other_org, "first", "guide", ["alpha beta"]), ch=ch)
    scope = ["first", "second"]
    before = await census.table_residue(org, "namespace", scope, ch=ch)
    # Every row: a chunk stores four, the title's word, the two words of its text and the
    # chunk row.
    assert before["loom.chunk_terms"] == 16

    assert await _erase(NAMESPACE_STEPS, org, scope) == 16

    assert await _postings(ch, org) == _expected("kept", "guide", 1, ["alpha beta", "gamma delta"])
    assert await _postings(ch, other_org) == _expected("first", "guide", 1, ["alpha beta"])
    after = await census.table_residue(org, "namespace", scope, ch=ch)
    assert (after["loom.chunk_terms"], after["loom.chunks"]) == (0, 0)
    assert await _erase(NAMESPACE_STEPS, org, scope) == 0


async def test_a_rebuild_changes_no_posting(ch: CHClient) -> None:
    """A version's chunks written again under another embedding model, as a rebuild of a
    namespace's vectors writes them, leave the postings a search reads as they were: the
    key holds no model, so the second write's rows replace the first's. Also fails when a
    rebuild of the table could not carry the view to the rebuilt loom.chunks: its plan
    takes a view with an explicit target that ClickHouse lists as a dependent."""
    from server.insights.store.provider_views import capture_rebuild_views

    org = unique_org("terms-rebuild")
    texts = ["alpha beta alpha gamma", "delta epsilon"]
    await chunks_repo.insert_chunks(_rows(org, "docs", "guide", texts, version=3), ch=ch)
    read = (
        "SELECT namespace, term, version_id, chunk_idx, term_count, doc_len, shared, "
        "source_uri, doc_version, user_id FROM loom.chunk_terms FINAL WHERE org = {org:String} "
        "ORDER BY namespace, term, version_id, chunk_idx "
        "SETTINGS select_sequential_consistency = 1"
    )
    before = await ch.query_all(read, params={"org": org})
    # two chunk rows; guide, alpha, beta and gamma; guide, delta and epsilon
    assert len(before) == 9

    rebuilt = _rows(org, "docs", "guide", texts, version=3, model="another-model")
    await chunks_repo.insert_chunks(rebuilt, ch=ch)
    assert await _chunks(ch, org) == 4
    assert await ch.query_all(read, params={"org": org}) == before

    plans = {plan.name: plan for plan in await capture_rebuild_views(ch=ch)}
    assert "TO loom.chunk_terms" in plans["chunk_terms_mv"].creation_sql()


async def _call(client: httpx.Client, op: str, **body: Any) -> dict[str, Any]:
    response = past_rate_limit_sync(lambda: client.post(f"/v1/{op}", json=body))
    assert response.status_code == 200, response.text
    return dict(response.json())


async def test_a_restored_version_has_its_postings(
    ch: CHClient, control_plane_url: str, mint_test_token: Any
) -> None:
    """A document written through the server has postings; a delete retires its version
    through loom.chunk_supersessions, whose `version_id` is the postings' id, and leaves
    the postings; a restore removes the retirement, and the postings are the ones the
    write stored. Fails when a delete removes postings a restore then lacks, or when
    the retirement's id is not the id the postings carry."""
    org = unique_org("terms-restore")
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer", "admin"], subject="w")
    uri = "doc://guide"
    retired = (
        "SELECT groupUniqArray(version_id) AS ids FROM loom.chunk_supersessions FINAL "
        "WHERE org = {org:String} AND namespace = 'docs' "
        "SETTINGS select_sequential_consistency = 1"
    )
    with httpx.Client(
        base_url=control_plane_url, headers={"Authorization": f"Bearer {token}"}, timeout=120
    ) as client:
        await _call(
            client,
            "knowledge.add",
            org=org,
            namespace="docs",
            source_uri=uri,
            content="Slate otters fish at dusk beside the tidal marsh.",
        )
        written = await _postings(ch, org)
        terms = {key[4] for key in written}
        assert {"", "slate", "otters", "tidal", "marsh"} <= terms and "at" not in terms
        [stored] = await ch.query_all(
            "SELECT groupUniqArray(version_id) AS ids, groupUniqArray("
            + version_id_sql("namespace", "source_uri", "doc_version")
            + ") AS of_chunks FROM loom.chunk_terms WHERE org = {org:String} AND term = ''",
            params={"org": org},
        )
        assert len(stored["ids"]) == 1 and stored["ids"] == stored["of_chunks"]

        await _call(client, "knowledge.delete", org=org, namespace="docs", source_uri=uri)
        [row] = await ch.query_all(retired, params={"org": org})
        assert row["ids"] == stored["ids"]
        assert await _postings(ch, org) == written

        await _call(client, "knowledge.restore", org=org, namespace="docs", source_uri=uri)
        assert await _postings(ch, org) == written
        live = await ch.query_one(
            "SELECT count() AS n FROM loom.chunks WHERE org = {org:String} AND namespace = 'docs'"
            " AND " + chunks_repo._LIVE_SQL,
            params={"org": org, "ns": "docs"},
        )
        assert live is not None and int(live["n"]) >= 1
