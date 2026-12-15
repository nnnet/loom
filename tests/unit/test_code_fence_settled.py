"""The publish fence's decision, asked of the rows a publication leaves at a path.

A writer retires a path's chunks, then its symbols, then writes the file row. The fence has
two legs for the time in between. A retirement that lands during the call changes what the
capture holds for the path between its two reads. One that began before the call leaves a live
file row that records chunks while every chunk row of the path is a tombstone. A settled file
with no definition chunk, such as one reduced to an exported constant, still has a live chunk,
so neither leg names it. No commit is placed in a history to decide this: `indexed_commit` is
the revision a row's content was resolved to, so a reverted file's live chunk rows can name a
commit far past its file row's.
"""

from __future__ import annotations

import hashlib
from typing import Any

import pytest

from server.code.app import branch_diff

HEAD = "a1" * 32
# the revision a reverted file's row names: the content came back to it
ROW = "b2" * 32
# the commit its surviving chunk row names, past that revision
CARRIED = "c3" * 32
BLOB = "d4" * 32


def _digest(rows: list[str]) -> str:
    return f"{len(rows)}:{hashlib.sha256(','.join(sorted(rows)).encode()).hexdigest()}"


def _symbol(path: str, name: str, kind: str = "function", commit: str = ROW) -> dict[str, Any]:
    return {
        "path": path,
        "symbol_id": f"{path}:{name}",
        "qualified_name": name,
        "kind": kind,
        "start_line": 1,
        "end_line": 2,
        "signature": f"{kind} {name}",
        "commit": commit,
        "fp": f"fp:{path}:{name}",
    }


def _chunk(
    chunk_id: str,
    text: str,
    commit: str,
    *,
    symbols: tuple[str, ...] = (),
    tombstoned: bool = False,
) -> dict[str, Any]:
    return {
        "chunk_id": chunk_id,
        "content_hash": text * 64 if text else "",
        "symbol_ids": list(symbols),
        "commit": commit,
        "tombstoned": tombstoned,
    }


class _Store:
    """`code_chunks`, `code_symbols` and the live `code_files` row of one namespace at `HEAD`,
    as `definition_capture`, `live_symbols_for_paths` and `definition_fingerprints` read them.

    A chunk row is live until it is tombstoned and counts as a definition when it carries text
    and a symbol id, which is the predicate the store's statements carry. `retire_after` fires
    once the nth capture read has begun, so a publication can be made to land between the two
    reads the fence takes.
    """

    def __init__(
        self,
        chunks: dict[str, list[dict[str, Any]]],
        symbols: dict[str, list[dict[str, Any]]],
        files: dict[str, dict[str, Any]],
        head: str = HEAD,
    ) -> None:
        self.chunks = chunks
        self.symbols = symbols
        self.files = files
        self.head = head
        self.captures = 0
        self.retire_after: tuple[int, str] | None = None

    def tombstone(self, path: str) -> None:
        """A publication's first writes at a path: the definition chunks and symbol rows it
        retires are tombstones and the file row is still the previous publication's."""
        for row in self.chunks.get(path, ()):
            if row["content_hash"] and row["symbol_ids"]:
                row["tombstoned"] = True
        self.symbols.pop(path, None)

    async def definition_capture(
        self, org: str, ns: str, paths: list[str], model: str = "", tier: str = "treesitter"
    ) -> tuple[dict[str, str], dict[str, set[str]]]:
        self.captures += 1
        if self.retire_after and self.captures > self.retire_after[0]:
            self.tombstone(self.retire_after[1])
            self.retire_after = None
        digests: dict[str, str] = {}
        origins: dict[str, set[str]] = {}
        for path in sorted(set(paths)):
            tagged = [
                c
                for c in self.chunks.get(path, ())
                if not c["tombstoned"] and c["content_hash"] and c["symbol_ids"]
            ]
            symbols = self.symbols.get(path, ())
            if not tagged and not symbols:
                continue
            digests[path] = ":".join(
                [
                    _digest([f"{c['chunk_id']}:{c['content_hash']}" for c in tagged])
                    if tagged
                    else "-",
                    _digest(
                        [
                            f"{s['symbol_id']}|{s['qualified_name']}|{s['kind']}|"
                            f"{s['start_line']}-{s['end_line']}|{s['signature']}"
                            for s in symbols
                        ]
                    )
                    if symbols
                    else "-",
                ]
            )
            for row in (*tagged, *symbols):
                if commit := row["commit"]:
                    origins.setdefault(commit, set()).add(path)
        return digests, origins

    async def live_symbols_for_paths(
        self, org: str, ns: str, paths: list[str], tier: str = "treesitter"
    ) -> dict[str, list[dict[str, Any]]]:
        return {p: list(self.symbols[p]) for p in paths if self.symbols.get(p)}

    async def definition_fingerprints(
        self, org: str, ns: str, paths: list[str], model: str = ""
    ) -> dict[tuple[str, str], str]:
        return {(p, s["symbol_id"]): s["fp"] for p in paths for s in self.symbols.get(p, ())}

    async def all_state_many(self, pairs):
        return {(org, ns): {"git_head": {"value": self.head}} for org, ns in pairs}

    async def file_manifest(self, org, ns, *, prefix="", paths=None, limit=0, deleted=False):
        if deleted:
            return {}
        matches = [
            (path, (row["blob"], ""))
            for path, row in sorted(self.files.items())
            if path.startswith(prefix) and (paths is None or path in paths)
        ]
        return dict(matches[:limit] if limit else matches)

    async def rows_after_head(
        self, org: str, ns: str, head: str, prefix: str, embedding_model: str
    ) -> bool:
        return False

    async def has_retired_file_chunks(
        self, org: str, ns: str, paths: tuple[str, ...], embedding_model: str
    ) -> bool:
        return any(
            self.files.get(path, {}).get("chunk_count", 0) > 0
            and bool(rows := self.chunks.get(path))
            and all(row["tombstoned"] for row in rows)
            for path in paths
        )


async def _settled(store: _Store, paths: tuple[str, ...] = ("lib.py",)) -> bool:
    """`_settled` for one namespace, captured exactly as the route captures it: the read's
    digests and the commits they name, then the digest of the rows and fingerprints the diff
    compared."""
    digests, commits = await store.definition_capture("o", "ns", list(paths), "m", "treesitter")
    held = branch_diff._Captured(
        digests,
        commits,
        tuple(paths),
        branch_diff.definitions_read_digest(
            await store.live_symbols_for_paths("o", "ns", list(paths), "treesitter"),
            await store.definition_fingerprints("o", "ns", list(paths), "m"),
        ),
    )
    return await branch_diff._settled(
        store,
        "o",
        {"ns": HEAD},
        "",
        manifests={"ns": {p: (store.files[p]["blob"], "") for p in paths}},
        paths=set(paths),
        captures={"ns": held},
    )


def _mirror(monkeypatch: pytest.MonkeyPatch, store: _Store, present: bool = True) -> None:
    """A mirror this process holds, answering as git does for the fixture's history: `ROW` is
    contained in `HEAD` and `CARRIED`, and `CARRIED` in neither of the other two — a revert's
    file, whose row names a revision the carries are past — with the tree at `HEAD` holding the
    rows' own blobs."""
    from server.code.app.index import gitrepo, mirrors

    history = {HEAD: {HEAD, CARRIED, ROW}, CARRIED: {CARRIED, ROW}, ROW: {ROW}}

    async def present_dir(cfg: Any) -> str:
        return "/x/w.git" if present else ""

    async def outside(git_dir: str, head: str, shas, *, timeout_s: float | None = None) -> set[str]:
        return {c for c in shas if c not in history.get(head, {head})}

    async def tree(
        git_dir: str, head: str, paths, timeout_s: float | None = None
    ) -> dict[str, str]:
        return {p: store.files[p]["blob"] for p in paths if p in store.files}

    monkeypatch.setattr(mirrors, "present_dir", present_dir)
    monkeypatch.setattr(gitrepo, "commits_outside", outside)
    monkeypatch.setattr(gitrepo, "tree_blobs_at", tree)


def _reverted() -> _Store:
    """`lib.py` edited and then reverted: its file row names the revision the content came back
    to, its surviving chunk row names a later commit, its definition chunk is a tombstone and
    the row's blob is the head's. The publication finished."""
    return _Store(
        chunks={
            "lib.py": [
                _chunk("1", "a", ROW, symbols=("s0",), tombstoned=True),
                _chunk("2", "b", CARRIED),
            ]
        },
        symbols={},
        files={"lib.py": {"commit": ROW, "blob": BLOB, "chunk_count": 2}},
    )


def _paused() -> _Store:
    """A deletion stopped before its file row: every chunk of the path is a tombstone, the
    symbol rows are gone and the row still records the chunks."""
    return _Store(
        chunks={"lib.py": [_chunk("1", "a", ROW, symbols=("s0",), tombstoned=True)]},
        symbols={},
        files={"lib.py": {"commit": ROW, "blob": BLOB, "chunk_count": 1}},
    )


def _constant() -> _Store:
    """The same file after its last function became a short exported constant: the function's
    chunk is a tombstone, the constant's chunk is live and untagged, and the row records one
    chunk and one symbol."""
    return _Store(
        chunks={
            "lib.py": [
                _chunk("1", "a", ROW, symbols=("s0",), tombstoned=True),
                _chunk("2", "b", CARRIED),
            ]
        },
        symbols={"lib.py": [_symbol("lib.py", "VERSION", "constant")]},
        files={"lib.py": {"commit": ROW, "blob": BLOB, "chunk_count": 1}},
    )


def _in_flight() -> _Store:
    """A publication caught between its tombstones and its file row: while the read runs, the
    path's definition chunk and symbol row become tombstones and the row stays live."""
    store = _Store(
        chunks={
            "lib.py": [
                _chunk("1", "a", ROW, symbols=("s0",)),
                _chunk("2", "b", CARRIED),
            ]
        },
        symbols={"lib.py": [_symbol("lib.py", "grow")]},
        files={"lib.py": {"commit": ROW, "blob": BLOB, "chunk_count": 2}},
    )
    store.retire_after = (1, "lib.py")
    return store


@pytest.mark.asyncio
async def test_a_reverted_files_carries_at_a_descendant_commit_read_settled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _reverted()
    _mirror(monkeypatch, store)
    assert await _settled(store) is True


@pytest.mark.asyncio
async def test_a_settled_constant_with_no_definition_chunk_reads_settled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last function replaced by an exported constant: one symbol, a tombstoned function
    chunk and one live untagged chunk."""
    store = _constant()
    _mirror(monkeypatch, store)
    assert await _settled(store) is True


@pytest.mark.parametrize("mirror", [True, False], ids=["with-mirror", "without-mirror"])
@pytest.mark.asyncio
async def test_a_publish_paused_between_its_tombstones_and_its_row_is_not_settled(
    monkeypatch: pytest.MonkeyPatch, mirror: bool
) -> None:
    """Both reads of the call see the same rows, so only the live file row over a wholly
    tombstoned path shows the publish."""
    store = _paused()
    _mirror(monkeypatch, store, present=mirror)
    assert await _settled(store) is False


@pytest.mark.asyncio
async def test_a_retirement_that_lands_under_the_read_is_not_settled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publication tombstones the definition chunk and the symbol row of `lib.py` while the
    read runs, before the fence reads them again: the path held definitions at the read and
    holds none after it, so the pair is not stable however the file row reads."""
    store = _in_flight()
    _mirror(monkeypatch, store)
    assert await _settled(store) is False


@pytest.mark.asyncio
async def test_a_process_with_no_mirror_reads_a_settled_path_settled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a mirror the tree and commit checks are left out and no commit is asked of
    git; the store checks answer alone."""
    from server.code.app.index import gitrepo

    store = _reverted()
    _mirror(monkeypatch, store, present=False)

    async def asked(git_dir: str, head: str, shas, *, timeout_s: float | None = None) -> set[str]:
        raise AssertionError("the fence asked git to place a commit with no mirror to answer it")

    monkeypatch.setattr(gitrepo, "commits_outside", asked)
    assert await _settled(store) is True
