"""A file deleted at HEAD leaves no live row behind: tombstone_file retires
its chunks, parser symbols, parser edges, caller guards, declined call sites,
contract facts and file row, each as a newer version of the same key, and
forgets the file's cached header text. The two disclosure tables are best
effort: their failure never keeps the file's own rows alive. The contract
facts are not: their failure fails the delete before the file row goes."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.code.app.index import ingest, ingest_headers, ingest_stats

PATH = "src/gone.cpp"


def _live(**key: Any) -> dict[str, Any]:
    return {"org": "o", "namespace": "n", "path": PATH, "version": 1, "tombstoned_at": None, **key}


class _Repo:
    def __init__(self, *, fail: str = "", contracts: list[dict[str, Any]] | None = None) -> None:
        self.fail = fail
        self.contracts = contracts or []
        self.inserted: dict[str, list[dict[str, Any]]] = {}
        self.order: list[str] = []
        self.tiers: list[tuple[str, str]] = []

    async def live_chunks_for_path(
        self, org: str, ns: str, path: str, model: str, *, with_embedding: bool
    ) -> list[dict[str, Any]]:
        assert with_embedding, "a tombstone keeps the vector the live row had"
        return [_live(chunk_id="c1"), _live(chunk_id="c2")]

    async def live_symbols_for_path(
        self, org: str, ns: str, path: str, tier: str
    ) -> list[dict[str, Any]]:
        self.tiers.append(("symbols", tier))
        return [_live(symbol_id="s1", name="f", qualified_name="DB::f")]

    async def live_edges_for_path(
        self, org: str, ns: str, path: str, tier: str
    ) -> list[dict[str, Any]]:
        self.tiers.append(("edges", tier))
        return [_live(from_symbol_id="s1", to_symbol_id="s9")]

    async def live_call_guards_for_path(self, org: str, ns: str, path: str) -> list[Any]:
        if self.fail == "guards":
            raise RuntimeError("code_caller_guards unavailable")
        return [_live(from_symbol_id="s1")]

    async def live_call_misses_for_path(self, org: str, ns: str, path: str) -> list[Any]:
        if self.fail == "misses":
            raise RuntimeError("code_call_sites_unresolved unavailable")
        return [_live(callee_name="helper", line=7)]

    async def live_contracts_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        if self.fail == "contracts":
            raise RuntimeError("code_contract_facets unavailable")
        return list(self.contracts)

    async def live_files_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return [_live(lang="cpp")]

    async def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        self.order.append(table)
        self.inserted.setdefault(table, []).extend(rows)


def _tombstone(repo: _Repo) -> ingest_stats.FileIngestStats:
    return asyncio.run(
        ingest.tombstone_file(repo, "o", "n", path=PATH, embedding_model="m")  # type: ignore[arg-type]
    )


def test_every_live_row_of_the_file_gets_a_tombstone_in_its_own_table() -> None:
    repo = _Repo()
    stats = _tombstone(repo)

    assert {t: len(rows) for t, rows in repo.inserted.items()} == {
        "code_chunks": 2,
        "code_symbols": 1,
        "code_edges": 1,
        "code_caller_guards": 1,
        "code_call_sites_unresolved": 1,
        "code_files": 1,
    }
    for rows in repo.inserted.values():
        # a newer version of the same key, marked retired
        assert all(r["tombstoned_at"] is not None and r["version"] > 1 for r in rows)
        assert all(r["path"] == PATH and r["namespace"] == "n" for r in rows)
    assert [r["chunk_id"] for r in repo.inserted["code_chunks"]] == ["c1", "c2"]
    assert [r["callee_name"] for r in repo.inserted["code_call_sites_unresolved"]] == ["helper"]
    # only the parser tier's rows: compiler-tier rows belong to their own pass
    assert repo.tiers == [("symbols", "treesitter"), ("edges", "treesitter")]
    assert (stats.chunks_tombstoned, stats.symbols_tombstoned, stats.edges_tombstoned) == (2, 1, 1)
    assert (stats.guards_tombstoned, stats.misses_tombstoned) == (1, 1)
    assert stats.symbol_names_removed == ["f"] and stats.symbols_tombstoned_ids == ["s1"]
    # a file with no contract row writes nothing to that table
    assert stats.contracts_tombstoned == 0


def test_a_deleted_file_takes_its_contract_rows_before_its_file_row() -> None:
    contracts = [
        _live(facet_kind="http_call", name="GET /v1/orders/{}", ordinal=0, line=12),
        _live(facet_kind="http_call", name="^GET /orders/{}", ordinal=0, line=12),
        _live(facet_kind="pkg_import", name="npm:@acme/orders#Client", ordinal=0, line=1),
    ]
    repo = _Repo(contracts=contracts)
    stats = _tombstone(repo)

    rows = repo.inserted["code_contract_facets"]
    assert [(r["facet_kind"], r["name"], r["line"]) for r in rows] == [
        (c["facet_kind"], c["name"], c["line"]) for c in contracts
    ]
    assert all(r["tombstoned_at"] is not None and r["version"] > 1 for r in rows)
    assert all(r["path"] == PATH and r["namespace"] == "n" for r in rows)
    assert stats.contracts_tombstoned == 3
    # the file row goes last, so a delete cut short is deleted again by the next pass
    assert repo.order.index("code_contract_facets") < repo.order.index("code_files")
    assert repo.order[-1] == "code_files"


def test_a_failing_contract_read_fails_the_delete_and_keeps_the_file_row() -> None:
    repo = _Repo(fail="contracts")
    with pytest.raises(RuntimeError, match="code_contract_facets unavailable"):
        _tombstone(repo)
    assert "code_contract_facets" not in repo.inserted
    assert "code_files" not in repo.inserted


@pytest.mark.parametrize("fail", ["guards", "misses"])
def test_a_failing_disclosure_table_still_retires_the_file(fail: str) -> None:
    repo = _Repo(fail=fail)
    stats = _tombstone(repo)
    table = "code_caller_guards" if fail == "guards" else "code_call_sites_unresolved"
    assert table not in repo.inserted
    assert len(repo.inserted["code_files"]) == 1
    assert len(repo.inserted["code_chunks"]) == 2
    assert (stats.guards_tombstoned if fail == "guards" else stats.misses_tombstoned) == 0


def test_the_cached_header_text_of_a_deleted_file_is_forgotten() -> None:
    ingest_headers._header_cache.put(("o", "n", PATH), "struct Gone {};")
    _tombstone(_Repo())
    assert ("o", "n", PATH) not in ingest_headers._header_cache


def test_a_tombstone_names_the_commit_of_the_row_it_retires() -> None:
    """code.branch.diff counts tombstones after `git_head` whatever commit they name: a
    deletion's rows say where the file was last written, not the commit being ingested."""

    class Repo(_Repo):
        async def live_files_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
            return [_live(lang="py", indexed_commit="h" * 40)]

        async def live_symbols_for_path(
            self, org: str, ns: str, path: str, tier: str
        ) -> list[dict[str, Any]]:
            return [_live(symbol_id="s1", name="f", indexed_commit="h" * 40)]

    repo = Repo()
    _tombstone(repo)
    for table in ("code_files", "code_symbols"):
        (row,) = repo.inserted[table]
        assert row["tombstoned_at"] is not None and row["indexed_commit"] == "h" * 40
