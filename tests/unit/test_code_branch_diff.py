"""code.branch.diff: the comparison, the two-sided authorization and the answer's limits.

The handler runs against an in-memory stand-in for the two namespaces' rows: files by blob,
tree-sitter definitions by path. The same handler runs against ClickHouse in
tests/integration/test_code_branch_diff.py.
"""

from __future__ import annotations

import hashlib
from typing import Any

import pytest

from server.code.api.models_branch import CodeBranchDiffInput
from server.code.app import branch_diff
from server.code.domain.index import repos as repos_mod
from server.code.domain.index.branch_diff import (
    diff_definitions,
    diff_files,
    same_blob,
    shared_changes,
)
from server.code.domain.index.repos import RepoConfig
from server.core.errors import AuthInsufficientError, PreconditionFailedError, ValidationError
from server.observability import degradations
from server.settings import settings

ORG = "acme"
TRUNK, FEATURE, OTHER, THIRD = "code-w-main", "code-w-feature", "code-w-other", "code-w-third"
H = {TRUNK: "a" * 40, FEATURE: "b" * 40, OTHER: "c" * 40, THIRD: "d" * 40}


def sym(
    path: str,
    name: str,
    start: int,
    end: int,
    sig: str = "",
    kind: str = "function",
    commit: str = "",
) -> dict:
    return {
        "path": path,
        "qualified_name": name,
        "kind": kind,
        "start_line": start,
        "end_line": end,
        "signature": sig or f"def {name}()",
        "symbol_id": f"{path}:{name}:{sig}",
        "indexed_commit": commit,
    }


class FakeRepo:
    """Files as path -> (blob, content hash), symbols as path -> rows, and definition
    fingerprints as (path, symbol_id) -> hash, per namespace."""

    def __init__(self, files: dict[str, dict[str, Any]], symbols: dict[str, dict[str, list]]):
        self.heads = dict(H)
        self.files = files
        self.symbols = symbols
        self.fps: dict[str, dict[tuple[str, str], str]] = {}
        # index-state rows other than `git_head`, per namespace
        self.state: dict[str, dict[str, str]] = {}
        self.fp_models: set[str] = set()
        self.reads: list[str] = []
        # paths whose live file row is untouched while every chunk of it is a tombstone
        self.retired: dict[str, set[str]] = {}
        # a write clock: the version `git_head` was set at, and each row write as
        # (path, indexed commit, version), per namespace
        self.clock = 0
        self.head_set_at: dict[str, int] = {}
        # when a repair at the head last recorded that it finished, per namespace
        self.repaired_at: dict[str, int] = {}
        self.row_writes: dict[str, list[tuple[str, str, int, bool]]] = {}
        # the newest row of a deleted path is a tombstone, holding the blob it retired
        self.deleted: dict[str, dict[str, tuple[str, str]]] = {}
        # the commit each path's newest row names; the files of a fixture sit at the head
        self.row_commit: dict[str, dict[str, str]] = {
            ns: {path: H[ns] for path in rows} for ns, rows in files.items() if ns in H
        }

    def tick(self) -> int:
        self.clock += 1
        return self.clock

    def write_files(self, ns: str, files: dict[str, tuple[str, str] | None], commit: str):
        """An ingest's rows: a file row per path at `commit`. A path given as None is
        tombstoned, and its tombstone keeps the commit of the row it retires, as the
        store's `tombstone_of` copies it."""
        commits = self.row_commit.setdefault(ns, {})
        for path, value in files.items():
            if value is None:
                retired = self.files[ns].pop(path, None)
                if retired is not None:
                    self.deleted.setdefault(ns, {})[path] = retired
                named = commits.get(path, "")
            else:
                self.files[ns][path] = value
                self.deleted.get(ns, {}).pop(path, None)
                named = commits[path] = commit
            self.row_writes.setdefault(ns, []).append((path, named, self.tick(), value is None))

    def set_state(self, ns: str, key: str, value: str) -> None:
        if key == "git_head":
            self.heads[ns] = value
            self.head_set_at[ns] = self.tick()
        else:
            self.state.setdefault(ns, {})[key] = value

    def finish_repair(self, ns: str) -> None:
        """A heal, a `--paths-file` repair or a reconcile pass at the head records that it
        finished: the `name_table` or `reconcile` row, written after the rows it wrote."""
        self.repaired_at[ns] = self.tick()

    def retire_definitions(self, ns: str, path: str, name: str = "", start: int = 1) -> None:
        """A publish between its tombstones and its file row: the path's symbol rows are
        tombstones and its definitions are gone from the live set `definition_capture`
        digests, while the file row is still live. Written by a worker whose clock trails the
        head's, so it adds no row version and the version count cannot see it, as
        `tombstone_file` writes it (chunks, symbols, then the file row). `name`, when given, is
        the definition the publication's own chunk carries instead."""
        self.symbols.setdefault(ns, {}).pop(path, None)
        for key in [k for k in self.fps.get(ns, {}) if k[0] == path]:
            self.fps[ns].pop(key)
        if name:
            self.symbols.setdefault(ns, {})[path] = [sym(path, name, start, start)]

    def publish_constant(self, ns: str, path: str, name: str) -> None:
        """The publication that replaced a path's last function with a short exported
        constant, every row of it written: the function's chunk is a tombstone, the
        replacement's chunk carries no definition tag (so no fingerprint), the symbol row is
        the constant's alone, and the file row names the publication that wrote it."""
        self.symbols.setdefault(ns, {})[path] = [sym(path, name, 1, 1, kind="constant")]
        for key in [k for k in self.fps.get(ns, {}) if k[0] == path]:
            self.fps[ns].pop(key)

    async def rows_after_head(self, org, ns, head, prefix, embedding_model):
        self.reads.append(f"rows:{ns}")
        return any(
            path.startswith(prefix)
            and at > self.head_set_at.get(ns, 0)
            and (
                (commit != head and not tombstone)
                or (tombstone and at > self.repaired_at.get(ns, 0))
            )
            for path, commit, at, tombstone in self.row_writes.get(ns, [])
        )

    async def has_retired_file_chunks(self, org, ns, paths, embedding_model):
        return any(path in self.retired.get(ns, ()) for path in paths)

    async def get_state(self, org: str, ns: str, key: str) -> str:
        assert key == "git_head"
        self.reads.append(f"state:{ns}")
        return self.heads.get(ns, "")

    async def all_state_many(self, pairs):
        out = {}
        for org, ns in pairs:
            self.reads.append(f"state:{ns}")
            rows = {k: {"value": v} for k, v in self.state.get(ns, {}).items()}
            if ns in self.heads:
                rows["git_head"] = {"value": self.heads[ns]}
            out[(org, ns)] = rows
        return out

    async def definition_capture(self, org, ns, paths, model="", tier="treesitter"):
        """What a definition read of `paths` is founded on: the digest of the live rows (each
        symbol's identity, kind, span and signature) and every commit those rows name. The
        store reads it with the definitions and again after them. As in the store, the
        digest is over the rows' own identity: the chunk rows it sees are keyed by their id
        and text hash, never by the definition they carry, so the tie between a definition
        and its text is the fingerprints' read, not this one."""
        self.reads.append(f"capture:{ns}")
        out: dict[str, str] = {}
        origins: dict[str, set[str]] = {}
        for p in sorted(set(paths)):
            rows = self.symbols.get(ns, {}).get(p, [])
            syms = sorted(
                f"{r['symbol_id']}|{r['qualified_name']}|{r['kind']}|"
                f"{r['start_line']}-{r['end_line']}|{r['signature']}"
                for r in rows
            )
            for row in rows:
                if commit := row["indexed_commit"]:
                    origins.setdefault(commit, set()).add(p)
            if not syms:
                continue
            out[p] = f"{len(syms)}:{hashlib.sha256(';'.join(syms).encode()).hexdigest()}"
        return out, origins

    async def file_manifest(self, org, ns, *, prefix="", paths=None, limit=0, deleted=False):
        self.reads.append(f"deleted:{ns}" if deleted else f"files:{ns}")
        held = self.deleted if deleted else self.files
        rows = {
            p: v
            for p, v in sorted(held.get(ns, {}).items())
            if p.startswith(prefix) and (paths is None or p in paths)
        }
        return dict(list(rows.items())[:limit]) if limit else rows

    async def live_symbols_for_paths(self, org, ns, paths, tier):
        assert tier == "treesitter"
        self.reads.append(f"symbols:{ns}")
        return {p: list(self.symbols.get(ns, {}).get(p, [])) for p in paths}

    async def definition_fingerprints(self, org, ns, paths, model=""):
        self.reads.append(f"fingerprints:{ns}")
        self.fp_models.add(model)
        return {k: v for k, v in self.fps.get(ns, {}).items() if k[0] in paths}


def blob(tag: str) -> tuple[str, str]:
    return (tag.ljust(40, "0"), tag.ljust(64, "1"))


def fixture() -> tuple[dict, dict]:
    """TRUNK is the base. FEATURE edits `lib.py`, adds `new.py`, drops `old.py`.
    OTHER also changes `lib.py:keep` and `lib.py:grow`, plus `other.py`."""
    files = {
        TRUNK: {
            "lib.py": blob("lib0"),
            "old.py": blob("old0"),
            "same.py": blob("same"),
            "other.py": blob("oth0"),
            "pkg/a.py": blob("a0"),
        },
        FEATURE: {
            "lib.py": blob("lib1"),
            "new.py": blob("new1"),
            "same.py": blob("same"),
            "other.py": blob("oth0"),
            "pkg/a.py": blob("a0"),
        },
        OTHER: {
            "lib.py": blob("lib2"),
            "old.py": blob("old0"),
            "same.py": blob("same"),
            "other.py": blob("oth2"),
            "pkg/a.py": blob("a0"),
        },
        THIRD: {
            "lib.py": blob("lib0"),
            "old.py": blob("old0"),
            "same.py": blob("same"),
            "other.py": blob("oth0"),
            "pkg/a.py": blob("a0"),
        },
    }
    symbols = {
        TRUNK: {
            "lib.py": [
                sym("lib.py", "keep", 1, 5),
                sym("lib.py", "grow", 7, 10),
                sym("lib.py", "gone", 12, 15),
                sym("lib.py", "retype", 17, 20, "def retype(a)"),
            ],
            "old.py": [sym("old.py", "legacy", 1, 3)],
            "other.py": [sym("other.py", "elsewhere", 1, 2)],
        },
        FEATURE: {
            "lib.py": [
                sym("lib.py", "keep", 3, 7),  # moved down two lines, otherwise equal
                sym("lib.py", "grow", 9, 16),  # grew
                sym("lib.py", "retype", 19, 22, "def retype(a, b)"),  # signature
                sym("lib.py", "fresh", 24, 26),
            ],
            "new.py": [sym("new.py", "brand_new", 1, 4)],
            "other.py": [sym("other.py", "elsewhere", 1, 2)],
        },
        OTHER: {
            "lib.py": [
                sym("lib.py", "keep", 1, 5),
                sym("lib.py", "grow", 7, 30),  # grew too
                sym("lib.py", "gone", 12, 15),
                sym("lib.py", "retype", 17, 20, "def retype(a)"),
            ],
            "old.py": [sym("old.py", "legacy", 1, 3)],
            "other.py": [sym("other.py", "elsewhere", 1, 9)],
        },
        THIRD: {
            "lib.py": [
                sym("lib.py", "keep", 1, 5),
                sym("lib.py", "grow", 7, 10),
                sym("lib.py", "gone", 12, 15),
                sym("lib.py", "retype", 17, 20, "def retype(a)"),
            ],
            "old.py": [sym("old.py", "legacy", 1, 3)],
            "other.py": [sym("other.py", "elsewhere", 1, 2)],
        },
    }
    return files, symbols


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch):
    from server.auth import authz

    files, symbols = fixture()
    fake = FakeRepo(files, symbols)
    readable = {TRUNK, FEATURE, OTHER, THIRD}

    async def row_reach(org: str, ns: str, role: Any = None) -> bool:
        return ns in readable

    monkeypatch.setattr(authz, "row_reach", row_reach)
    monkeypatch.setattr(branch_diff, "CodeRepo", lambda: fake)
    entries = [
        RepoConfig(
            org=ORG,
            namespace=ns,
            repo="acme/w",
            git_dir="/x/w.git",
            git_remote="https://github.com/acme/w.git",
            git_branch=branch,
            path_prefixes=("",),
            github_token="",
        )
        for ns, branch in (
            (TRUNK, "main"),
            (FEATURE, "feature"),
            (OTHER, "other"),
            (THIRD, "third"),
        )
    ]
    entries.append(
        RepoConfig(
            org=ORG,
            namespace="code-elsewhere",
            repo="acme/other-repo",
            git_dir="/x/o.git",
            git_remote="https://github.com/acme/other-repo.git",
            git_branch="main",
            path_prefixes=("",),
            github_token="",
        )
    )
    monkeypatch.setattr(repos_mod, "configured_repos", lambda: entries)
    readable_set = readable
    return fake, readable_set


def call(**kw: Any) -> CodeBranchDiffInput:
    return CodeBranchDiffInput(org=ORG, namespace=FEATURE, against=TRUNK, **kw)


# ---- the pure comparison -----------------------------------------------------


def test_files_are_judged_by_blob_and_fall_back_to_the_content_hash() -> None:
    assert same_blob(("b" * 40, "x"), ("b" * 40, "y"))
    assert not same_blob(("b" * 40, "x"), ("c" * 40, "x"))
    assert same_blob(("", "h"), ("b" * 40, "h"))
    assert not same_blob(("", ""), ("", ""))
    head = {"a": blob("a1"), "b": blob("b0"), "n": blob("n")}
    base = {"a": blob("a0"), "b": blob("b0"), "r": blob("r")}
    d = diff_files(head, base)
    assert (d.added, d.removed, d.changed) == (["n"], ["r"], ["a"])


def test_two_reads_of_the_same_definitions_digest_equal_and_a_moved_span_does_not() -> None:
    from server.code.domain.index.branch_diff import definitions_read_digest

    rows = [sym("f.py", "f", 1, 3, "def f(a)"), sym("f.py", "g", 5, 7, "def g()")]
    fps = {("f.py", rows[0]["symbol_id"]): "a0", ("f.py", rows[1]["symbol_id"]): "b0"}
    assert definitions_read_digest({"f.py": rows}, fps) == definitions_read_digest(
        {"f.py": list(rows)}, dict(fps)
    )
    moved = [dict(rows[0], start_line=2, end_line=4), rows[1]]
    assert (
        definitions_read_digest({"f.py": rows}, fps)["f.py"]
        != (definitions_read_digest({"f.py": moved}, fps)["f.py"])
    )
    retied = {**fps, ("f.py", rows[0]["symbol_id"]): "a1"}
    assert (
        definitions_read_digest({"f.py": rows}, fps)["f.py"]
        != (definitions_read_digest({"f.py": rows}, retied)["f.py"])
    )
    # a path neither read returned is absent on both
    assert definitions_read_digest({"f.py": []}, {}) == {}


def test_a_definition_that_only_moved_is_counted_not_listed() -> None:
    head = {"f.py": [sym("f.py", "a", 5, 9), sym("f.py", "b", 11, 12)]}
    base = {"f.py": [sym("f.py", "a", 1, 5), sym("f.py", "b", 7, 9), sym("f.py", "c", 20, 21)]}
    changes, moved = diff_definitions(head, base)
    assert [(c.qualified_name, c.change, c.reasons) for c in changes] == [
        ("b", "changed", ("size",)),
        ("c", "removed", ()),
    ]
    assert moved == 1


def test_a_body_edit_is_a_change_and_an_equal_text_that_moved_is_not() -> None:
    base = {"f.py": [sym("f.py", "a", 1, 5), sym("f.py", "b", 7, 9), sym("f.py", "c", 11, 12)]}
    head = {"f.py": [sym("f.py", "a", 1, 5), sym("f.py", "b", 9, 11), sym("f.py", "c", 13, 14)]}
    ids = {n: f"f.py:{n}:" for n in "abc"}
    base_fps = {("f.py", ids["a"]): "a0", ("f.py", ids["b"]): "b0", ("f.py", ids["c"]): "c0"}
    # `a` keeps its span and signature with another line inside; `b` moved with its text;
    # `c` moved and has no fingerprint on the head side, so only its span and signature count
    head_fps = {("f.py", ids["a"]): "a1", ("f.py", ids["b"]): "b0"}
    changes, moved = diff_definitions(head, base, head_fps, base_fps)
    assert [(c.qualified_name, c.change, c.reasons) for c in changes] == [
        ("a", "changed", ("body",))
    ]
    assert moved == 2


def test_an_overload_added_above_another_does_not_change_both() -> None:
    old = sym("f.py", "run", 1, 3, "run(int)")
    head = {"f.py": [sym("f.py", "run", 1, 3, "run(str)"), sym("f.py", "run", 5, 7, "run(int)")]}
    changes, moved = diff_definitions(head, {"f.py": [old]})
    assert [(c.change, c.head["signature"]) for c in changes] == [("added", "run(str)")]
    assert moved == 1


def _overloads(*rows: dict) -> dict[str, list[dict]]:
    return {"f.py": list(rows)}


def test_an_added_overload_does_not_share_a_change_with_another_overload() -> None:
    base = _overloads(sym("f.py", "f", 1, 3, "def f(a)"), sym("f.py", "f", 5, 7, "def f(b)"))
    # here adds f(a, b); the sibling grows f(a)
    here, _ = diff_definitions(
        _overloads(*base["f.py"], sym("f.py", "f", 9, 11, "def f(a, b)")), base
    )
    there, _ = diff_definitions(
        _overloads(sym("f.py", "f", 1, 5, "def f(a)"), sym("f.py", "f", 7, 9, "def f(b)")), base
    )
    assert [c.change for c in here] == ["added"] and [c.change for c in there] == ["changed"]
    assert shared_changes(here, there) == []


def test_each_changed_overload_pairs_with_the_same_overload_there() -> None:
    base = _overloads(sym("f.py", "f", 1, 3, "def f(a)"), sym("f.py", "f", 5, 7, "def f(b)"))
    # here grows both overloads; the sibling grows only f(b)
    here, _ = diff_definitions(
        _overloads(sym("f.py", "f", 1, 4, "def f(a)"), sym("f.py", "f", 6, 9, "def f(b)")), base
    )
    there, _ = diff_definitions(
        _overloads(sym("f.py", "f", 1, 3, "def f(a)"), sym("f.py", "f", 5, 12, "def f(b)")), base
    )
    shared = shared_changes(here, there)
    assert [(h.base or {}).get("signature") for h, _ in shared] == ["def f(b)"]
    assert [(t.head or {}).get("end_line") for _, t in shared] == [12]


# ---- the handler --------------------------------------------------------------


@pytest.mark.asyncio
async def test_files_and_definitions_of_the_two_heads(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.files_added == ["new.py"]
    assert out.files_removed == ["old.py"]
    assert out.files_changed == ["lib.py"]
    by_name = {(d.qualified_name): d for d in out.definitions}
    assert {n: d.change for n, d in by_name.items()} == {
        "grow": "changed",
        "retype": "changed",
        "gone": "removed",
        "fresh": "added",
        "brand_new": "added",
        "legacy": "removed",
    }
    assert by_name["grow"].reasons == ["size"]
    assert by_name["retype"].reasons == ["signature"]
    assert (by_name["grow"].start_line, by_name["grow"].end_line) == (9, 16)
    assert (by_name["grow"].base_start_line, by_name["grow"].base_end_line) == (7, 10)
    assert by_name["retype"].base_signature == "def retype(a)"
    assert by_name["gone"].start_line == 0 and by_name["gone"].base_start_line == 12
    # `keep` shifted two lines and is neither listed nor an overlap candidate
    assert "keep" not in by_name and out.definitions_moved == 1
    assert out.definitions_total == 6 and not out.truncated and out.definitions_complete


@pytest.mark.asyncio
async def test_the_answer_pins_both_heads_and_says_tip_to_tip(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.namespace == FEATURE and out.head.git_head == H[FEATURE]
    assert out.base.namespace == TRUNK and out.base.git_head == H[TRUNK]
    assert out.head.git_branch == "feature" and out.base.git_branch == "main"
    assert "tip to tip" in out.compares and "not a merge-base" in out.compares
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_head_that_moves_during_the_read_is_flagged(world) -> None:
    fake, _ = world
    original = fake.live_symbols_for_paths

    async def moving(org, ns, paths, tier):
        fake.heads[FEATURE] = "e" * 40
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = moving
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and not out.heads_stable


@pytest.mark.asyncio
async def test_a_paused_ingest_slice_is_not_presented_as_a_stable_diff(world) -> None:
    """The worker wrote the first round of FEATURE's next commit and stopped: its slice
    cursor names that commit and `git_head` still names the one before. The rows already
    hold the new commit's file, so the answer must not claim a stable pair of heads."""
    from server.code.app.index.pass_stream import SLICE_KEY

    fake, _ = world
    fake.files[FEATURE]["half.py"] = blob("half")  # a file of the unpublished commit
    fake.state[FEATURE] = {SLICE_KEY: f"{H[FEATURE]}..{'e' * 40}:1"}
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "half.py" in out.files_added
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_bootstrap_between_slices_on_against_is_not_a_stable_diff(world) -> None:
    from server.code.app.index.bootstrap import CURSOR_KEY

    fake, _ = world
    fake.state[TRUNK] = {CURSOR_KEY: "500"}
    out = await branch_diff.handle_code_branch_diff(call())
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_slice_that_pauses_during_the_read_is_flagged(world) -> None:
    from server.code.app.index.pass_stream import SLICE_KEY

    fake, _ = world
    original = fake.live_symbols_for_paths

    async def pausing(org, ns, paths, tier):
        fake.state[TRUNK] = {SLICE_KEY: f"{H[TRUNK]}..{'e' * 40}:1"}
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = pausing
    out = await branch_diff.handle_code_branch_diff(call())
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_cleared_cursors_leave_the_pair_stable(world) -> None:
    from server.code.app.index.bootstrap import CURSOR_KEY
    from server.code.app.index.pass_stream import SLICE_KEY

    fake, _ = world
    fake.state[FEATURE] = {SLICE_KEY: "", CURSOR_KEY: ""}
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


class PreviousBuild:
    """One commit ingested the way the build before the publish fence ran it
    (`CommitStream.step` and `_ingest_commit_files` there): each round's rows, then the
    slice cursor only when rounds are left, so a one-round commit never writes one; at
    the end the cursor is cleared when one was written, and then `git_head` moves."""

    def __init__(self, fake: FakeRepo, ns: str, sha: str, rounds: list[dict]) -> None:
        from server.code.app.index.pass_stream import SLICE_KEY

        self.fake, self.ns, self.sha, self.rounds = fake, ns, sha, rounds
        self.key, self.base, self.wrote = SLICE_KEY, fake.heads[ns], False

    def round(self, i: int) -> None:
        self.fake.write_files(self.ns, self.rounds[i], self.sha)
        if i + 1 < len(self.rounds):
            self.fake.set_state(self.ns, self.key, f"{self.base}..{self.sha}:{i + 1}")
            self.wrote = True

    def clear_cursor(self) -> None:
        if self.wrote:
            self.fake.set_state(self.ns, self.key, "")

    def move_head(self) -> None:
        self.fake.set_state(self.ns, "git_head", self.sha)


@pytest.mark.asyncio
async def test_a_previous_build_one_round_commit_is_not_a_stable_diff(world) -> None:
    """A worker on the previous build wrote FEATURE's next commit in one round: no slice
    cursor, `git_head` still at the commit before, the rows already holding the new one."""
    fake, _ = world
    old = PreviousBuild(fake, FEATURE, "e" * 40, [{"half.py": blob("half")}])
    old.round(0)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "half.py" in out.files_added
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_an_older_worker_on_a_slower_clock_is_fenced_by_the_tree(world, monkeypatch) -> None:
    """N-1's one-round apply from a worker whose clock trails the one that wrote the
    head: no slice cursor, and its `git_head` write loses under FINAL, so both state
    reads name the old head. Its row's version is below the head's too, so the version
    count cannot see it. The row is not the head's file: the head's tree does not hold
    `half.py`, which is the evidence that works whatever the writers' clocks."""
    fake, _ = world
    trees = {
        H[TRUNK]: {p: b for p, (b, _) in fake.files[TRUNK].items()},
        H[FEATURE]: {p: b for p, (b, _) in fake.files[FEATURE].items()},
    }

    async def tree(org: str, ns: str, head: str, prefix: str):
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[TRUNK] = fake.clock + 10  # the worker that wrote the head ran ahead
    fake.write_files(TRUNK, {"half.py": blob("half")}, "e" * 40)
    assert fake.row_writes[TRUNK][-1][2] <= fake.head_set_at[TRUNK]
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and "half.py" in out.files_removed
    assert not out.heads_stable
    fake.set_state(TRUNK, "git_head", "e" * 40)
    trees["e" * 40] = {p: b for p, (b, _) in fake.files[TRUNK].items()}
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == "e" * 40 and out.heads_stable


def _trees(fake: FakeRepo) -> dict[str, dict[str, str]]:
    return {H[ns]: {p: b for p, (b, _) in fake.files[ns].items()} for ns in (TRUNK, FEATURE)}


@pytest.mark.parametrize("namespace", [TRUNK, OTHER])
@pytest.mark.asyncio
async def test_a_file_retired_between_the_manifest_and_definitions_makes_the_diff_unstable(
    world, monkeypatch, namespace: str
) -> None:
    fake, _ = world
    trees = _trees(fake)
    fake.head_set_at[namespace] = fake.clock + 10
    old = PreviousBuild(fake, namespace, "e" * 40, [{"lib.py": None}])
    original = fake.definition_capture

    async def tree(org, ns, head, paths):
        return trees.get(head)

    async def capture(org, ns, paths, model, tier):
        if ns == namespace and "lib.py" in fake.files[ns]:
            old.round(0)
            fake.symbols[ns].pop("lib.py")
        return await original(org, ns, paths, model, tier)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    monkeypatch.setattr(fake, "definition_capture", capture)
    out = await branch_diff.handle_code_branch_diff(call(overlaps=namespace == OTHER))
    assert fake.row_writes[namespace][-1][2] < fake.head_set_at[namespace]
    assert "lib.py" in out.files_changed
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_deletion_the_head_tree_still_holds_is_fenced_by_the_tree(
    world, monkeypatch
) -> None:
    """A previous-build worker deletes `same.py` before it publishes its head, from a clock
    behind the head's: the tombstone's version is below the head's, so the version count
    cannot see it, and the file has no live row, so the manifest has nothing to be compared
    with the tree. The head's tree still holds the blob the tombstone retired, which is
    evidence whatever the writers' clocks say; once `git_head` names a tree without the
    file, the deletion is the head's and the pair is stable."""
    fake, _ = world
    trees = _trees(fake)

    async def tree(org: str, ns: str, head: str, paths):
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[FEATURE] = fake.clock + 10  # the worker that wrote the head ran ahead
    fake.write_files(FEATURE, {"same.py": None}, "e" * 40)
    assert fake.row_writes[FEATURE][-1][2] <= fake.head_set_at[FEATURE]
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "same.py" in out.files_removed
    assert not out.heads_stable
    fake.set_state(FEATURE, "git_head", "e" * 40)
    trees["e" * 40] = {p: b for p, (b, _) in fake.files[FEATURE].items()}
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == "e" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_file_the_branch_refuses_at_its_published_head_is_not_a_delete_in_progress(
    world, monkeypatch
) -> None:
    """A file indexed on two branches, then excluded by an ignore file on one of them without
    being edited: the index retires it there, and the head's tree keeps the same blob the
    tombstone retired. The head's own rules refuse the path, so the pair is settled. A delete
    of a path those rules take reads unstable, as it did."""
    from server.code.app.index import gitrepo

    fake, _ = world
    trees = _trees(fake)

    async def tree(org: str, ns: str, head: str, paths):
        return trees.get(head)

    async def show(git_dir: str, sha: str, path: str, max_bytes: int = 0):
        return b"same.py\n" if (sha, path) == (H[FEATURE], ".loomignore") else None

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    monkeypatch.setattr(gitrepo, "show_file", show)
    fake.head_set_at[FEATURE] = fake.clock + 10
    fake.write_files(FEATURE, {"same.py": None}, "e" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "same.py" in out.files_removed
    assert out.heads_stable
    fake.write_files(FEATURE, {"pkg/a.py": None}, "e" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert "pkg/a.py" in out.files_removed
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_delete_of_a_generated_infix_file_ingest_still_indexes_keeps_the_pair_unstable(
    world, monkeypatch
) -> None:
    """With the builtin denylist on, a `.generated.` file is refused for its text but ingest
    still declares its definitions, so it is a file the index holds. Its delete, in progress
    while the head's tree still holds the blob, is a publish not yet named by the head."""
    fake, _ = world
    monkeypatch.setattr(settings, "code_ingest_denylist_builtin", True)
    for ns in (TRUNK, FEATURE):
        fake.write_files(ns, {"pkg/api.generated.py": blob("gen")}, H[ns])
    trees = _trees(fake)

    async def tree(org: str, ns: str, head: str, paths):
        return trees.get(head)

    async def show(git_dir: str, sha: str, path: str, max_bytes: int = 0):
        return None

    from server.code.app.index import gitrepo

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    monkeypatch.setattr(gitrepo, "show_file", show)
    fake.head_set_at[FEATURE] = fake.clock + 10
    fake.write_files(FEATURE, {"pkg/api.generated.py": None}, "e" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert "pkg/api.generated.py" in out.files_removed
    assert not out.heads_stable


async def _refusing_world(world, monkeypatch, show) -> None:
    """The setup of a path the head's own ignore file refuses: `same.py` deleted on the
    feature branch while the head's tree still holds its blob, the rule files read through
    `show`."""
    from server.code.app.index import gitrepo

    fake, _ = world
    trees = _trees(fake)

    async def tree(org: str, ns: str, head: str, paths):
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    monkeypatch.setattr(gitrepo, "show_file", show)
    fake.head_set_at[FEATURE] = fake.clock + 10
    fake.write_files(FEATURE, {"same.py": None}, "e" * 40)


@pytest.mark.asyncio
async def test_a_stalled_rule_file_read_leaves_the_pair_unstable(world, monkeypatch) -> None:
    """The ignore file and `.gitattributes` are read from the mirror inside the comparison's
    own budget. A read that never returns ends with the budget, and the pair reads unstable:
    a read that did not complete is not a rule that refused the path."""
    import asyncio

    async def show(git_dir: str, sha: str, path: str, max_bytes: int = 0):
        await asyncio.Event().wait()

    await _refusing_world(world, monkeypatch, show)
    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", 0.2)
    out = await asyncio.wait_for(branch_diff.handle_code_branch_diff(call()), timeout=5)
    assert "same.py" in out.files_removed
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_the_two_rule_file_reads_share_one_deadline(world, monkeypatch) -> None:
    """Each read finishes inside the budget and the two together do not. One deadline covers
    both, so the second read does not get a budget of its own and the pair reads unstable;
    the same reads inside the budget refuse the path and read stable."""
    import asyncio

    async def show(git_dir: str, sha: str, path: str, max_bytes: int = 0):
        await asyncio.sleep(0.2)
        return b"same.py\n" if path == ".loomignore" else None

    await _refusing_world(world, monkeypatch, show)
    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", 0.3)
    out = await branch_diff.handle_code_branch_diff(call())
    assert "same.py" in out.files_removed
    assert not out.heads_stable
    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", 5.0)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


@pytest.mark.asyncio
@pytest.mark.parametrize("retired", [blob("moved"), ("", "")], ids=["other-blob", "no-blob"])
async def test_a_tombstone_that_did_not_retire_the_trees_file_is_left_alone(
    world, monkeypatch, retired
) -> None:
    """A tombstone whose blob is not the one the head's tree holds retired a file the head
    no longer holds (it was rewritten since, or the index came to decline it), and one older
    than the `blob_sha` column cannot be told from a tree id: neither makes the pair unstable,
    as a live row of that kind does not."""
    fake, _ = world
    trees = _trees(fake)

    async def tree(org: str, ns: str, head: str, paths):
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[FEATURE] = fake.clock + 10
    fake.write_files(FEATURE, {"same.py": None}, "e" * 40)
    fake.deleted[FEATURE]["same.py"] = retired
    out = await branch_diff.handle_code_branch_diff(call())
    assert "same.py" in out.files_removed and out.heads_stable


@pytest.mark.asyncio
async def test_a_branch_only_file_deleted_before_publication_makes_the_diff_unstable(
    world, monkeypatch
) -> None:
    fake, _ = world
    trees = _trees(fake)
    fake.head_set_at[FEATURE] = fake.clock + 10

    async def tree(org, ns, head, paths):
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.deleted[FEATURE] = {"old-history.py": blob("old")}
    before = await branch_diff.handle_code_branch_diff(call())
    assert before.heads_stable and "new.py" in before.files_added

    old = PreviousBuild(fake, FEATURE, "e" * 40, [{"new.py": None}])
    old.round(0)
    fake.symbols[FEATURE].pop("new.py")
    out = await branch_diff.handle_code_branch_diff(call())
    assert fake.row_writes[FEATURE][-1][2] < fake.head_set_at[FEATURE]
    assert out.head.git_head == H[FEATURE] and "new.py" not in out.files_added
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_truncated_tombstone_manifest_does_not_certify_stability(world, monkeypatch):
    fake, _ = world
    monkeypatch.setattr(settings, "code_branch_diff_max_manifest_files", 5)
    fake.deleted[FEATURE] = {f"gone-{i}.py": blob(str(i)) for i in range(6)}

    async def tree(org, ns, head, paths):
        return {}

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    assert not (await branch_diff.handle_code_branch_diff(call())).heads_stable


@pytest.mark.asyncio
async def test_the_tombstone_limit_does_not_apply_without_a_mirror(world, monkeypatch):
    fake, _ = world
    monkeypatch.setattr(settings, "code_branch_diff_max_manifest_files", 5)
    fake.deleted[FEATURE] = {f"gone-{i}.py": blob(str(i)) for i in range(6)}

    async def tree(org, ns, head, paths):
        return None

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    assert (await branch_diff.handle_code_branch_diff(call())).heads_stable


@pytest.mark.asyncio
async def test_the_diff_reads_its_manifests_with_the_heads_consistency(world, monkeypatch):
    from server.core.ch import sequential_reads_active

    fake, _ = world
    original = fake.file_manifest

    async def manifest(org, ns, **kwargs):
        rows = await original(org, ns, **kwargs)
        if ns == FEATURE and not kwargs.get("deleted") and sequential_reads_active():
            rows["published.py"] = blob("published")
        return rows

    monkeypatch.setattr(fake, "file_manifest", manifest)
    out = await branch_diff.handle_code_branch_diff(call())
    assert "published.py" in out.files_added
    assert out.heads_stable


@pytest.mark.asyncio
async def test_slow_provenance_reads_leave_the_diff_available(world, monkeypatch):
    import asyncio

    async def slow(*_args):
        await asyncio.sleep(1)
        return {"commit": H[FEATURE]}

    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", 0.01)
    monkeypatch.setattr(branch_diff, "index_as_of", slow)
    degradations.begin()
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable
    assert out.as_of == out.against_as_of == {}
    # as a failed provenance read is
    assert [n for n in degradations.current() if n.startswith("code_index: as_of_unread")]


@pytest.mark.asyncio
async def test_a_tree_listing_that_fails_is_not_agreement(world, monkeypatch) -> None:
    """The file leg asks the head's tree for the blobs at the manifest's paths. A listing that
    runs out of the divergence budget, as a large tree does, used to come back as no mirror
    does, so the leg stopped judging exactly when it could not read: a failed read answered as
    agreement. A read that did not complete is not an index that agrees with its head."""
    from server.code.app.index import gitrepo, mirrors

    fake, _ = world

    async def present(cfg) -> str:
        return "/x/w.git"

    async def timed_out(git_dir: str, head: str, paths, timeout_s: float = 0.0):
        raise gitrepo.GitTimedOut(f"git ls-tree timed out after {timeout_s}s")

    async def fetched(git_dir: str, shas, *, timeout_s=None):
        return []

    monkeypatch.setattr(mirrors, "present_dir", present)
    monkeypatch.setattr(gitrepo, "tree_blobs_at", timed_out)
    monkeypatch.setattr(gitrepo, "missing_commits", fetched)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "lib.py" in out.files_changed
    assert out.files_added == ["new.py"]
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_head_the_mirror_has_not_fetched_leaves_the_leg_out(world, monkeypatch) -> None:
    """A mirror behind the index cannot be asked about a commit it does not have, and the leg
    is out of the fence exactly as it is without a mirror: the heads, the capture and the
    ancestry stand, and a head that is not there is not a read that failed."""
    from server.code.app.index import gitrepo, mirrors

    fake, _ = world

    async def present(cfg) -> str:
        return "/x/w.git"

    async def not_a_tree(git_dir: str, head: str, paths, timeout_s: float = 0.0):
        raise gitrepo.GitError("git ls-tree -r -z rc=128: fatal: not a tree object")

    async def unfetched(git_dir: str, shas, *, timeout_s=None):
        return list(shas)

    monkeypatch.setattr(mirrors, "present_dir", present)
    monkeypatch.setattr(gitrepo, "tree_blobs_at", not_a_tree)
    monkeypatch.setattr(gitrepo, "missing_commits", unfetched)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and out.files_added == ["new.py"]
    assert out.heads_stable


@pytest.mark.asyncio
@pytest.mark.parametrize("budget_s, listing_s, asked", [(30.0, 0.01, True), (0.01, 0.05, False)])
async def test_the_head_check_after_a_failed_listing_gets_what_is_left_of_the_budget(
    world, monkeypatch, budget_s, listing_s, asked
) -> None:
    """The listing and the `cat-file` that follows it share one divergence budget: the second
    read gets the remainder, never a fresh full budget, and a spent budget skips it and
    leaves the leg's failure standing (unstable)."""
    import asyncio

    from server.code.app.index import gitrepo, mirrors

    fake, _ = world
    seen: list[float | None] = []

    async def present(cfg) -> str:
        return "/x/w.git"

    async def slow_failure(git_dir: str, head: str, paths, timeout_s: float = 0.0):
        await asyncio.sleep(listing_s)
        raise gitrepo.GitError("git ls-tree rc=128: fatal: not a tree object")

    async def unfetched(git_dir: str, shas, *, timeout_s=None):
        if len(shas) == 1:
            seen.append(timeout_s)
        return list(shas)

    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", budget_s)
    monkeypatch.setattr(mirrors, "present_dir", present)
    monkeypatch.setattr(gitrepo, "tree_blobs_at", slow_failure)
    monkeypatch.setattr(gitrepo, "missing_commits", unfetched)
    out = await branch_diff.handle_code_branch_diff(call())
    if asked:
        assert seen and all(0 < t < budget_s for t in seen)
        assert out.heads_stable
    else:
        assert seen == []
        assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_retirement_that_lands_under_the_read_is_not_settled(world) -> None:
    """A publish tombstones a path's chunks and symbols before its file row. Caught while the
    read runs, the path holds definitions when the diff reads them and none when the fence
    reads them again — the whole of what a retirement leaves, decided at the path, with no
    commit placed in a history and no clock compared."""
    fake, _ = world
    original = fake.rows_after_head
    retired = False

    async def retire(*args, **kwargs):
        nonlocal retired
        if not retired:
            retired = True
            fake.retire_definitions(FEATURE, "lib.py")
        return await original(*args, **kwargs)

    fake.rows_after_head = retire
    out = await branch_diff.handle_code_branch_diff(call())
    assert retired
    assert out.head.git_head == H[FEATURE] and "lib.py" in out.files_changed
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_settled_file_whose_last_function_became_a_constant_reads_stable(world) -> None:
    """A file whose last function became a short exported constant: the publication that
    replaced it wrote its own rows — the function's chunk is a tombstone, the
    replacement's chunk carries no definition tag, and the symbol row is the constant's alone.
    One symbol and no live tagged chunk, so neither count settles it; the capture holds the
    same row either side of the read, and that is the answer."""
    fake, _ = world
    fake.publish_constant(FEATURE, "lib.py", "VERSION")
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == H[FEATURE] and "lib.py" in out.files_changed
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_publish_that_retied_a_definition_after_the_reads_is_not_settled(world) -> None:
    """A publish keeps every chunk's id and text hash and every symbol row, and changes only
    which text a listed definition is read from: the capture's digest of the live rows is
    equal either side of the read, and the fingerprint the diff weighed the definition by
    is not. The check after the read asks the same reads the diff was built from, so the
    tie is seen, and the answer is not called stable."""
    fake, _ = world
    original = fake.definition_fingerprints
    retied = False

    async def retie(org, ns, paths, model=""):
        nonlocal retied
        out = await original(org, ns, paths, model)
        if ns == TRUNK and not retied:
            retied = True
            # the definition's text now comes from another chunk; no row the capture
            # digests moved, and none names a commit the head does not hold
            fake.fps.setdefault(TRUNK, {})[("lib.py", "lib.py:grow:def grow()")] = "c0ffee"
        return out

    fake.definition_fingerprints = retie
    out = await branch_diff.handle_code_branch_diff(call())
    assert retied
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_the_check_after_the_read_asks_the_three_reads_the_diff_was_built_from(
    world,
) -> None:
    """The fence re-reads the capture, the symbol rows and the fingerprints, over exactly
    the paths the diff read them for: a publish that landed in any of the three is not
    read as a pair that held still."""
    fake, _ = world
    asked: list[tuple[str, str, tuple[str, ...]]] = []
    for kind, name in (
        ("capture", "definition_capture"),
        ("symbols", "live_symbols_for_paths"),
        ("fingerprints", "definition_fingerprints"),
    ):
        original = getattr(fake, name)

        def record(org, ns, paths, *rest, _kind=kind, _original=original):
            asked.append((_kind, ns, tuple(sorted(paths))))
            return _original(org, ns, paths, *rest)

        setattr(fake, name, record)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable
    for kind in ("capture", "symbols", "fingerprints"):
        for ns in (FEATURE, TRUNK):
            assert len([a for a in asked if a[0] == kind and a[1] == ns]) == 2, (kind, ns)
    paths = sorted(out.files_added + out.files_removed + out.files_changed)
    assert {p for k, _, ps in asked if k == "symbols" for p in ps} == set(paths)


@pytest.mark.asyncio
async def test_a_retirement_at_a_path_the_diff_does_not_report_cannot_change_the_answer(
    world,
) -> None:
    """The fence is put to the paths the definitions were read for, not to every path a
    manifest holds: a path live on both sides and absent from the diff can retire without
    changing a definition the answer lists: the pair still held."""
    fake, _ = world
    fake.retire_definitions(FEATURE, "same.py")  # live on both sides, absent from the diff
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_previous_build_cursor_cleared_before_git_head_is_not_a_stable_diff(
    world,
) -> None:
    """The previous build cleared the slice cursor of a two-round commit before it moved
    `git_head`: between the two writes neither marks the commit."""
    fake, _ = world
    rounds = [{"half.py": blob("half")}, {"old.py": None}]
    old = PreviousBuild(fake, TRUNK, "e" * 40, rounds)
    old.round(0)
    old.round(1)
    old.clear_cursor()
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and "old.py" not in out.files_removed
    assert not out.heads_stable
    old.move_head()
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == "e" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_previous_build_commit_that_only_deletes_is_not_a_stable_diff(world) -> None:
    """The commit before the head wrote `lib.py`, so its tombstone names the head's
    commit, not the commit being ingested. A deletion-only round still reads as unpublished
    until `git_head` moves."""
    fake, _ = world
    old = PreviousBuild(fake, TRUNK, "e" * 40, [{"lib.py": None}])
    old.round(0)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and "lib.py" in out.files_added
    assert not out.heads_stable
    old.move_head()
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == "e" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_read_paused_across_a_previous_build_write_is_flagged(world) -> None:
    """The read pauses between its manifests and its definitions while a previous-build
    worker writes the first round of TRUNK's next commit. Both state reads see the same
    head and no cursor; the rows the read used are newer than that head."""
    fake, _ = world
    old = PreviousBuild(fake, TRUNK, "e" * 40, [{"lib.py": blob("lib1")}])
    original = fake.live_symbols_for_paths

    async def paused(org, ns, paths, tier):
        if ns == TRUNK and not old.fake.row_writes.get(TRUNK):
            old.round(0)
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = paused
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and not fake.state.get(TRUNK)
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_slower_clock_writer_that_changes_definitions_after_the_manifest_is_fenced(
    world, monkeypatch
) -> None:
    """N-1's one-round apply lands its definition rows after this read captured TRUNK's
    file manifest and before it reads the definitions: no file row, no cursor, and a clock
    behind the head's, so the version count cannot see it and the file rows, unchanged,
    say nothing either. The answer lists a definition the head does not name. The rows the
    read used are not the rows it captured, which no writer's clock can fake."""
    fake, _ = world
    trees = {
        H[TRUNK]: {p: b for p, (b, _) in fake.files[TRUNK].items()},
        H[FEATURE]: {p: b for p, (b, _) in fake.files[FEATURE].items()},
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[TRUNK] = fake.clock + 10  # the worker that wrote the head ran ahead
    original = fake.live_symbols_for_paths
    wrote = False

    async def paused(org, ns, paths, tier):
        nonlocal wrote
        if ns == TRUNK and not wrote:
            wrote = True
            # the previous build's first row for its next commit: a definition, no file row
            fake.symbols[TRUNK]["lib.py"] = [
                *fake.symbols[TRUNK]["lib.py"],
                sym("lib.py", "unpublished", 30, 34),
            ]
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = paused
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and not fake.state.get(TRUNK)
    assert any(d.qualified_name.endswith("unpublished") for d in out.definitions)
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_path_with_no_rows_when_read_is_fenced_too(world, monkeypatch) -> None:
    """`new.py` has no definition rows on TRUNK when the read captures them, so the capture
    holds nothing for it. A previous-build worker writes its first definition there while
    the read runs; the check after the read must look at the paths the read asked about,
    not only the ones that held rows."""
    fake, _ = world
    trees = {
        H[TRUNK]: {p: b for p, (b, _) in fake.files[TRUNK].items()},
        H[FEATURE]: {p: b for p, (b, _) in fake.files[FEATURE].items()},
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[TRUNK] = fake.clock + 10
    assert "new.py" not in fake.symbols[TRUNK]
    original = fake.live_symbols_for_paths
    wrote = False

    async def paused(org, ns, paths, tier):
        nonlocal wrote
        if ns == TRUNK and not wrote:
            wrote = True
            fake.symbols[TRUNK]["new.py"] = [sym("new.py", "unpublished", 1, 4)]
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = paused
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == H[TRUNK] and not fake.state.get(TRUNK)
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_row_that_names_a_commit_the_head_does_not_hold_is_fenced(
    world, monkeypatch
) -> None:
    """N-1 wrote TRUNK's symbol row for its next commit before this read captured the file
    manifest: the file rows never moved, the cursor is clear, and the writer's clock is
    behind the head's, so the version count sees nothing and a capture taken during the read
    sees a state that does not move either. The row names a commit the head does not
    contain, which is the one thing no clock can fake."""
    fake, _ = world
    trees = {
        H[TRUNK]: {p: b for p, (b, _) in fake.files[TRUNK].items()},
        H[FEATURE]: {p: b for p, (b, _) in fake.files[FEATURE].items()},
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.head_set_at[TRUNK] = fake.clock + 10
    fake.symbols[TRUNK]["lib.py"] = [
        *fake.symbols[TRUNK]["lib.py"],
        sym("lib.py", "unpublished", 30, 34, commit="e" * 40),
    ]

    async def outside(org: str, ns: str, head: str, origins: dict[str, set[str]]) -> bool:
        return ns == TRUNK and origins.get("e" * 40) == {"lib.py"}

    monkeypatch.setattr(branch_diff, "_definitions_outside_head", outside)
    out = await branch_diff.handle_code_branch_diff(call())
    assert any(d.qualified_name.endswith("unpublished") for d in out.definitions)
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_row_that_names_the_head_itself_leaves_the_pair_stable(world, monkeypatch) -> None:
    """A heal, or a re-index, writes a row naming the head: it is the head's row, and the
    commits the read named are all the head's."""
    fake, _ = world
    trees = {
        H[TRUNK]: {p: b for p, (b, _) in fake.files[TRUNK].items()},
        H[FEATURE]: {p: b for p, (b, _) in fake.files[FEATURE].items()},
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    fake.symbols[TRUNK]["lib.py"] = [
        *fake.symbols[TRUNK]["lib.py"],
        sym("lib.py", "healed", 30, 34, commit=H[TRUNK]),
    ]

    async def outside(org: str, ns: str, head: str, origins: dict[str, set[str]]) -> bool:
        return bool(origins.keys() - {head})

    monkeypatch.setattr(branch_diff, "_definitions_outside_head", outside)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_tracked_file_the_index_declines_leaves_the_pair_stable(world, monkeypatch) -> None:
    """A binary sits in the head's tree beside the indexed source and no live row holds it:
    the index declines it on purpose (the denylist, a binary, a path outside the
    repository's prefixes, a submodule), so its absence is declared, not evidence."""
    fake, _ = world
    logo = "f" * 40
    trees = {
        H[TRUNK]: {**{p: b for p, (b, _) in fake.files[TRUNK].items()}, "assets/logo.png": logo},
        H[FEATURE]: {
            **{p: b for p, (b, _) in fake.files[FEATURE].items()},
            "assets/logo.png": logo,
        },
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_row_older_than_its_blob_column_leaves_the_pair_stable(world, monkeypatch) -> None:
    """A live row written before `blob_sha` existed carries '' there while the head's tree
    holds a blob for its path: the row cannot be told from the tree at all, which is not
    evidence that it is another commit's file."""
    fake, _ = world
    fake.files[TRUNK]["legacy.py"] = ("", "")
    trees = {
        H[TRUNK]: {
            **{p: b for p, (b, _) in fake.files[TRUNK].items()},
            "legacy.py": "1" * 40,
        },
        H[FEATURE]: {
            **{p: b for p, (b, _) in fake.files[FEATURE].items()},
            "legacy.py": "1" * 40,
        },
    }

    async def tree(org: str, ns: str, head: str, paths) -> dict[str, str] | None:
        return trees.get(head)

    monkeypatch.setattr(branch_diff, "_head_tree", tree)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.heads_stable


@pytest.mark.asyncio
async def test_rows_written_at_the_head_itself_leave_the_pair_stable(world) -> None:
    """A heal after `git_head` moved rewrites rows at that head (the reconcile); a
    published commit's rows were all written before its head. Neither is unpublished."""
    fake, _ = world
    old = PreviousBuild(fake, FEATURE, "e" * 40, [{"half.py": blob("half")}])
    old.round(0)
    old.move_head()
    fake.write_files(FEATURE, {"new.py": blob("new1")}, "e" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.head.git_head == "e" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_tombstone_written_after_the_head_settles_once_a_repair_finished(world) -> None:
    """A reconcile or a heal that retires a file after `git_head` moved writes a tombstone no
    different from a previous-build deletion, so it counts while the repair runs or when none
    has run. Once the repair records that it finished, with no new commit, the pair settles."""
    fake, _ = world
    fake.set_state(TRUNK, "git_head", "e" * 40)
    fake.write_files(TRUNK, {"old.py": None}, "e" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert not out.heads_stable
    fake.finish_repair(TRUNK)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == "e" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_tombstone_written_after_the_repair_finished_is_not_settled_by_it(world) -> None:
    """The record settles what the repair wrote before it, not the next repair's tombstones
    (a second one still running) and not a previous-build deletion that came after."""
    fake, _ = world
    fake.set_state(TRUNK, "git_head", "e" * 40)
    fake.write_files(TRUNK, {"old.py": None}, "e" * 40)
    fake.finish_repair(TRUNK)
    assert (await branch_diff.handle_code_branch_diff(call())).heads_stable
    fake.write_files(TRUNK, {"other.py": None}, "e" * 40)
    assert not (await branch_diff.handle_code_branch_diff(call())).heads_stable
    fake.finish_repair(TRUNK)
    assert (await branch_diff.handle_code_branch_diff(call())).heads_stable


@pytest.mark.asyncio
async def test_a_commit_written_after_the_repair_is_unstable_until_it_is_indexed(world) -> None:
    """A repair's record does not settle a commit the head does not name yet: its rows read
    unstable until `git_head` moves to it, as before."""
    fake, _ = world
    fake.set_state(TRUNK, "git_head", "e" * 40)
    fake.write_files(TRUNK, {"old.py": None}, "e" * 40)
    fake.finish_repair(TRUNK)
    fake.write_files(TRUNK, {"new.py": blob("new")}, "f" * 40)
    assert not (await branch_diff.handle_code_branch_diff(call())).heads_stable
    fake.set_state(TRUNK, "git_head", "f" * 40)
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.base.git_head == "f" * 40 and out.heads_stable


@pytest.mark.asyncio
async def test_a_sibling_publishing_a_commit_makes_the_overlaps_unstable(world) -> None:
    from server.code.app.index.pass_stream import SLICE_KEY

    fake, _ = world
    fake.state[OTHER] = {SLICE_KEY: f"{H[OTHER]}..{'e' * 40}:0"}
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert [o.namespace for o in out.overlaps] == [OTHER]
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_a_sibling_paused_across_a_previous_build_write_is_flagged(world) -> None:
    """A previous-build worker writes OTHER's next commit while the overlap reads it:
    the overlap row would name OTHER's old head over rows of the new commit."""
    fake, _ = world
    old = PreviousBuild(fake, OTHER, "e" * 40, [{"lib.py": blob("lib3")}])
    original = fake.live_symbols_for_paths

    async def paused(org, ns, paths, tier):
        if ns == OTHER and not fake.row_writes.get(OTHER):
            old.round(0)
        return await original(org, ns, paths, tier)

    fake.live_symbols_for_paths = paused
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert [o.git_head for o in out.overlaps] == [H[OTHER]]
    assert not out.heads_stable


@pytest.mark.asyncio
@pytest.mark.parametrize("sibling", [OTHER, THIRD], ids=["differs-elsewhere", "matches-the-base"])
async def test_a_sibling_retiring_a_named_file_before_its_row_changes_is_unstable(
    world, sibling
) -> None:
    """`old.py` is a path the diff names. The sibling's file row for it still matches the
    base while a previous-build worker has already retired its chunks: the change is in
    progress, whether or not the sibling differs from the base on any other path."""
    fake, _ = world
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert out.heads_stable
    fake.retired[sibling] = {"old.py"}
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert not out.heads_stable


@pytest.mark.asyncio
async def test_fingerprints_are_read_under_the_served_embedding_model(world) -> None:
    from server.embedding.embedder import get_embedder

    fake, _ = world
    await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert fake.fp_models == {get_embedder().model_name}


@pytest.mark.asyncio
async def test_path_prefix_narrows_both_sides(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call(path_prefix="pkg/"))
    assert (out.files_added, out.files_removed, out.files_changed) == ([], [], [])
    assert out.definitions == []


@pytest.mark.asyncio
async def test_each_list_is_cut_at_the_limit_with_its_total(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call(limit=2))
    assert out.truncated
    assert len(out.definitions) == 2 and out.definitions_total == 6
    assert (out.files_added_total, out.files_removed_total, out.files_changed_total) == (1, 1, 1)


def _only_grow_changes(fake: FakeRepo) -> None:
    """On `lib.py` alone, FEATURE, OTHER and THIRD each change `grow` and nothing else, so
    each list of the answer holds one entry and a limit of one cuts none of the diff's own."""
    trunk = fake.symbols[TRUNK]["lib.py"]

    def grown(end: int) -> list[dict]:
        return [
            sym("lib.py", "grow", 7, end) if s["qualified_name"] == "grow" else s for s in trunk
        ]

    fake.symbols[FEATURE]["lib.py"] = grown(16)
    fake.symbols[OTHER]["lib.py"] = grown(30)
    fake.files[THIRD]["lib.py"] = blob("lib3")
    fake.symbols[THIRD]["lib.py"] = grown(31)


@pytest.mark.asyncio
async def test_the_overlaps_are_cut_at_the_limit_and_say_so(world) -> None:
    """Two siblings that each share one definition with the diff, at a limit of one: the
    answer lists one overlap and is truncated. Its own lists hold one entry each, so only
    the overlaps can say so."""
    fake, _ = world
    _only_grow_changes(fake)
    both = await branch_diff.handle_code_branch_diff(
        call(overlaps=True, path_prefix="lib.py", limit=2)
    )
    assert [o.namespace for o in both.overlaps] == [OTHER, THIRD] and not both.truncated
    out = await branch_diff.handle_code_branch_diff(
        call(overlaps=True, path_prefix="lib.py", limit=1)
    )
    assert out.definitions_total == 1 and len(out.definitions) == 1
    assert [o.namespace for o in out.overlaps] == [OTHER]
    assert out.truncated


@pytest.mark.asyncio
async def test_the_skipped_siblings_are_cut_at_the_limit_and_say_so(world) -> None:
    fake, readable = world
    _only_grow_changes(fake)
    readable.difference_update({OTHER, THIRD})
    full = await branch_diff.handle_code_branch_diff(
        call(overlaps=True, path_prefix="lib.py", limit=2)
    )
    assert [s["namespace"] for s in full.overlaps_skipped] == [OTHER, THIRD]
    assert not full.truncated
    out = await branch_diff.handle_code_branch_diff(
        call(overlaps=True, path_prefix="lib.py", limit=1)
    )
    assert [s["namespace"] for s in out.overlaps_skipped] == [OTHER]
    assert out.truncated


@pytest.mark.asyncio
async def test_the_definition_read_stops_at_its_path_cap_and_says_so(world, monkeypatch) -> None:
    monkeypatch.setattr(settings, "code_branch_diff_max_definition_paths", 1)
    out = await branch_diff.handle_code_branch_diff(call())
    assert not out.definitions_complete
    assert {d.path for d in out.definitions} == {"lib.py"}
    assert out.files_added_total == 1 and out.files_removed_total == 1


@pytest.mark.asyncio
async def test_a_manifest_over_its_cap_asks_for_a_narrower_prefix(world, monkeypatch) -> None:
    monkeypatch.setattr(settings, "code_branch_diff_max_manifest_files", 3)
    with pytest.raises(ValidationError, match="path_prefix"):
        await branch_diff.handle_code_branch_diff(call())


@pytest.mark.asyncio
async def test_overlaps_name_the_other_branches_that_change_the_same_definitions(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    names = [o.namespace for o in out.overlaps]
    # OTHER changes `grow` (and `other.py`, which FEATURE does not touch); THIRD changes
    # nothing; the other repository is never a candidate
    assert names == [OTHER]
    [overlap] = out.overlaps
    assert overlap.git_head == H[OTHER] and overlap.git_branch == "other"
    assert overlap.definitions == [
        {
            "path": "lib.py",
            "qualified_name": "grow",
            "kind": "function",
            "change": "changed",
            "change_there": "changed",
        }
    ]
    assert overlap.definitions_total == 1
    assert out.overlaps_skipped == []
    assert out.heads_stable


@pytest.mark.asyncio
async def test_a_body_edit_with_the_same_span_and_signature_is_listed_and_overlaps(
    world,
) -> None:
    fake, _ = world
    keep = ("lib.py", "lib.py:keep:")
    # FEATURE and OTHER both patch a line inside `keep`; THIRD holds the trunk's text
    fake.fps = {
        TRUNK: {keep: "k0"},
        FEATURE: {keep: "k1"},
        OTHER: {keep: "k2"},
        THIRD: {keep: "k0"},
    }
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    by_name = {d.qualified_name: d for d in out.definitions}
    assert by_name["keep"].change == "changed" and by_name["keep"].reasons == ["body"]
    assert (by_name["keep"].start_line, by_name["keep"].end_line) == (3, 7)
    assert out.definitions_moved == 0 and out.definitions_total == 7
    [overlap] = out.overlaps
    assert overlap.namespace == OTHER
    assert [d["qualified_name"] for d in overlap.definitions] == ["keep", "grow"]
    assert overlap.definitions_total == 2


@pytest.mark.asyncio
async def test_overlaps_are_off_unless_asked(world) -> None:
    fake, _ = world
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.overlaps == [] and out.overlaps_skipped == []
    assert not any(r.endswith(OTHER) for r in fake.reads)


@pytest.mark.asyncio
async def test_an_unreadable_sibling_is_skipped_and_disclosed(world) -> None:
    _, readable = world
    readable.discard(OTHER)
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert out.overlaps == []
    assert {"namespace": OTHER, "reason": "not_readable"} in out.overlaps_skipped


@pytest.mark.asyncio
async def test_a_sibling_without_an_index_is_disclosed(world) -> None:
    fake, _ = world
    del fake.heads[OTHER]
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert {"namespace": OTHER, "reason": "not_indexed"} in out.overlaps_skipped


@pytest.mark.asyncio
async def test_siblings_beyond_the_cap_are_disclosed(world, monkeypatch) -> None:
    monkeypatch.setattr(settings, "code_branch_diff_max_overlap_namespaces", 1)
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert {"namespace": THIRD, "reason": "over_cap"} in out.overlaps_skipped
    assert [o.namespace for o in out.overlaps] == [OTHER]


@pytest.mark.asyncio
async def test_the_cap_counts_only_readable_siblings(world, monkeypatch) -> None:
    _, readable = world
    monkeypatch.setattr(settings, "code_branch_diff_max_overlap_namespaces", 1)
    # OTHER sorts first and is unreadable: THIRD, readable, takes the one slot
    readable.discard(OTHER)
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert out.overlaps_skipped == [{"namespace": OTHER, "reason": "not_readable"}]
    # THIRD unreadable: it is never named over the cap, only as not readable
    readable.add(OTHER)
    readable.discard(THIRD)
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert [o.namespace for o in out.overlaps] == [OTHER]
    assert out.overlaps_skipped == [{"namespace": THIRD, "reason": "not_readable"}]


# ---- fail closed ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_unreadable_against_refuses_before_any_read(world) -> None:
    fake, readable = world
    readable.discard(TRUNK)
    with pytest.raises(AuthInsufficientError):
        await branch_diff.handle_code_branch_diff(call())
    assert fake.reads == []


@pytest.mark.asyncio
async def test_an_unreadable_namespace_refuses_before_any_read(world) -> None:
    fake, readable = world
    readable.discard(FEATURE)
    with pytest.raises(AuthInsufficientError):
        await branch_diff.handle_code_branch_diff(call())
    assert fake.reads == []


@pytest.mark.asyncio
async def test_unreadable_overlap_candidates_never_refuse_the_pair(world) -> None:
    _, readable = world
    readable.difference_update({OTHER, THIRD})
    out = await branch_diff.handle_code_branch_diff(call(overlaps=True))
    assert out.files_changed == ["lib.py"]


@pytest.mark.asyncio
async def test_against_must_be_another_namespace(world) -> None:
    with pytest.raises(ValidationError):
        await branch_diff.handle_code_branch_diff(
            CodeBranchDiffInput(org=ORG, namespace=FEATURE, against=FEATURE)
        )


@pytest.mark.asyncio
async def test_a_side_without_an_indexed_head_refuses(world) -> None:
    fake, _ = world
    del fake.heads[TRUNK]
    with pytest.raises(PreconditionFailedError, match=TRUNK):
        await branch_diff.handle_code_branch_diff(call())


# ---- the merge-base divergence ---------------------------------------------------


def _git(root, *args: str) -> str:
    import subprocess

    return subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def mirror(world, tmp_path, monkeypatch):
    """A real repository as the shared mirror: `main` and `feature` fork at one commit,
    then each gains one; the fake's indexed heads are the two tips."""
    import dataclasses

    fake, _ = world
    root = tmp_path / "w"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "t")
    shas = {}
    for name in ("fork", "feature", "trunk"):
        if name == "feature":
            _git(root, "checkout", "-q", "-b", "feature")
        elif name == "trunk":
            _git(root, "checkout", "-q", "main")
        (root / f"{name}.txt").write_text(name)
        _git(root, "add", f"{name}.txt")
        _git(root, "commit", "-q", "-m", name)
        shas[name] = _git(root, "rev-parse", "HEAD")
    entries = [
        dataclasses.replace(c, git_dir=str(root / ".git")) if c.repo == "acme/w" else c
        for c in repos_mod.configured_repos()
    ]
    monkeypatch.setattr(repos_mod, "configured_repos", lambda: entries)
    fake.heads[FEATURE], fake.heads[TRUNK] = shas["feature"], shas["trunk"]
    return fake, shas


@pytest.mark.asyncio
async def test_the_divergence_gives_the_merge_base_and_both_counts(mirror) -> None:
    _, shas = mirror
    out = await branch_diff.handle_code_branch_diff(call())
    d = out.divergence
    assert (d.state, d.merge_base, d.ahead, d.behind, d.reason) == (
        "known",
        shas["fork"],
        1,
        1,
        "",
    )
    assert out.head.git_head == shas["feature"] and out.base.git_head == shas["trunk"]


@pytest.mark.asyncio
async def test_a_head_the_mirror_lacks_leaves_the_divergence_unknown(mirror) -> None:
    fake, _ = mirror
    fake.heads[FEATURE] = "f" * 40
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.divergence.state == "unknown" and out.divergence.merge_base == ""
    assert out.divergence.reason == "head_not_in_mirror: " + "f" * 40
    # the tip-to-tip comparison is answered all the same
    assert out.files_changed == ["lib.py"]


@pytest.mark.asyncio
async def test_a_missing_head_can_skip_tombstone_overflow_with_no_live_files(
    mirror, monkeypatch
) -> None:
    fake, _ = mirror
    fake.deleted[FEATURE] = {"gone.py": blob("gone"), "retired.py": blob("retired")}
    monkeypatch.setattr(settings, "code_branch_diff_max_manifest_files", 1)
    assert await branch_diff._tree_holds(fake, ORG, FEATURE, "f" * 40, {}, "", None)


@pytest.mark.asyncio
async def test_without_a_mirror_the_divergence_is_unknown_and_the_call_answers(world) -> None:
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.divergence.state == "unknown"
    assert out.divergence.reason.startswith("no_git_mirror")
    assert out.files_added == ["new.py"]


@pytest.mark.asyncio
async def test_a_head_that_could_pass_for_an_option_is_refused_before_the_divergence_reads(
    mirror, monkeypatch
) -> None:
    from server.code.app.index import gitrepo

    fake, _ = mirror
    ran: list[tuple[str, ...]] = []

    async def spy(git_dir: str, *args: str, **_kw: object) -> str:
        ran.append(args)
        # the one read that may follow a failure: the other head is present
        return "x commit 1\n" if args[0] == "cat-file" else ""

    monkeypatch.setattr(gitrepo, "_git", spy)
    fake.heads[FEATURE] = "--output=refused.txt"
    out = await branch_diff.handle_code_branch_diff(call())
    assert out.divergence.state == "unknown" and out.divergence.merge_base == ""
    assert out.divergence.reason.startswith("git_failed")
    assert not any("--output=refused.txt" in " ".join(a) for a in ran)
    # the tip-to-tip comparison is answered all the same
    assert out.files_changed == ["lib.py"]


@pytest.mark.asyncio
async def test_provenance_names_only_the_pinned_head(world) -> None:
    """`index_as_of` serves a namespace from a 30 s cache. Warmed at FEATURE's previous
    commit, it would name that commit beside the head the comparison pinned; a block of
    the pinned head itself is kept."""
    from server.code.app import common

    def block(commit: str) -> dict[str, Any]:
        return {"commit": commit, "branch": "", "lag_commits": 0, "stale": False}

    common._AS_OF_CACHE.put((ORG, FEATURE), (block("9" * 40), ""))
    common._AS_OF_CACHE.put((ORG, TRUNK), (block(H[TRUNK]), ""))
    try:
        out = await branch_diff.handle_code_branch_diff(call())
    finally:
        common._AS_OF_CACHE.pop((ORG, FEATURE))
        common._AS_OF_CACHE.pop((ORG, TRUNK))
    assert out.head.git_head == H[FEATURE] and out.as_of == {}
    assert out.against_as_of["commit"] == H[TRUNK]


@pytest.mark.asyncio
async def test_a_stalled_mirror_lookup_stays_inside_the_divergence_budget(
    mirror, monkeypatch
) -> None:
    """The divergence reads fail at once, and the `cat-file` that looks for a missing head
    then stalls. It gets what is left of the divergence budget, not the general Git
    timeout, and the call answers."""
    import asyncio

    from server.code.app.index import gitrepo

    monkeypatch.setattr(settings, "code_branch_diff_divergence_timeout_s", 0.5)
    monkeypatch.setattr(settings, "code_git_timeout_s", 30.0)

    async def stalled(git_dir: str, *args: str, timeout_s=None, **_kw: object) -> str:
        if args[0] != "cat-file":
            raise gitrepo.GitError("fatal: bad object")
        limit = settings.code_git_timeout_s if timeout_s is None else timeout_s
        try:
            await asyncio.wait_for(asyncio.sleep(60), limit)
        except TimeoutError:
            raise gitrepo.GitTimedOut(f"git cat-file timed out after {limit}s") from None
        return ""

    monkeypatch.setattr(gitrepo, "_git", stalled)
    out = await asyncio.wait_for(branch_diff.handle_code_branch_diff(call()), 5)
    assert (out.divergence.state, out.divergence.reason) == ("unknown", "git_timeout")
    assert out.files_changed == ["lib.py"]


@pytest.mark.asyncio
async def test_a_git_read_past_its_time_raises_a_typed_timeout(tmp_path, monkeypatch) -> None:
    """The Git helper raises GitTimedOut for a read that ran out of time, and
    `merge_base` passes it on to a caller that set the bound, so `code.branch.diff` tells
    a timeout from a failure by type. Outside a bound a failed read raises GitError and
    only an unrelated history answers '': a caller that notes a degraded read tells the
    two apart, and `code.branch.diff` keeps that reason through `_divergence`."""
    from server.code.app.index import gitrepo

    async def stalled(proc, stdin=None, *, timeout_s: float, group: bool = False):
        await gitrepo.kill_and_reap(proc)
        raise TimeoutError

    monkeypatch.setattr(gitrepo, "communicate_or_kill", stalled)
    with pytest.raises(gitrepo.GitTimedOut):
        await gitrepo.merge_base(str(tmp_path), "a" * 40, "b" * 40, timeout_s=0.5)
    with pytest.raises(gitrepo.GitError):
        await gitrepo.merge_base(str(tmp_path), "a" * 40, "b" * 40)


@pytest.mark.asyncio
async def test_a_merge_base_timeout_is_reported_as_a_timeout(mirror, monkeypatch) -> None:
    """`merge-base` runs out of the divergence budget while the count answers."""
    from server.code.app.index import gitrepo

    async def slow_merge_base(git_dir: str, *args: str, timeout_s=None, **_kw: object) -> str:
        if args[0] == "merge-base":
            raise gitrepo.GitTimedOut(f"git merge-base timed out after {timeout_s}s")
        return "1\t1\n" if args[0] == "rev-list" else ""

    monkeypatch.setattr(gitrepo, "_git", slow_merge_base)
    out = await branch_diff.handle_code_branch_diff(call())
    assert (out.divergence.state, out.divergence.reason) == ("unknown", "git_timeout")


def test_the_head_blobs_are_read_for_exactly_the_paths_asked(tmp_path) -> None:
    """`blobs_at` is one `cat-file --batch-check` over the paths the manifest named: the
    same objects `git rev-parse <rev>:<path>` names, no path it was not asked about, a path
    the rev does not hold absent, and a name with a newline in it still one record."""
    import asyncio
    import subprocess

    from server.code.app.index import gitrepo

    work = tmp_path / "r"
    work.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *gitrepo.UNQUOTED_PATHS, "-C", str(work), *args],
            check=True,
            capture_output=True,
        ).stdout.decode()

    git("init", "-q")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    (work / "a.py").write_text("a\n")
    (work / "d").mkdir()
    (work / "d" / "b.py").write_text("b\n")
    (work / "d" / "odd\nname.py").write_text("c\n")
    git("add", "-A")
    git("commit", "-qm", "one")
    head = git("rev-parse", "HEAD").strip()
    asked = ["a.py", "d/b.py", "d/odd\nname.py", "gone.py"]
    blobs = asyncio.run(gitrepo.tree_blobs_at(str(work / ".git"), head, asked))
    assert set(blobs) == {"a.py", "d/b.py", "d/odd\nname.py"}
    for path, blob in blobs.items():
        assert git("rev-parse", f"{head}:{path}").strip() == blob
    # a path not asked for is not read, whatever the tree holds
    assert "d" not in blobs and "d/" not in blobs
    wide = asked + [f"absent-{i}.py" for i in range(gitrepo.TREE_PATHSPEC_MAX)]
    assert asyncio.run(gitrepo.tree_blobs_at(str(work / ".git"), head, wide)) == blobs
    assert asyncio.run(gitrepo.tree_blobs_at(str(work / ".git"), head, [])) == {}
    with pytest.raises(gitrepo.GitError):
        asyncio.run(gitrepo.tree_blobs_at(str(work / ".git"), "e" * 40, asked))


def test_a_root_file_lookup_lists_only_the_path_asked(monkeypatch) -> None:
    """A lookup of a file at the repository root is one `ls-tree` limited to that path, under
    the caller's deadline: it does not list the tree and filter the output."""
    import asyncio

    from server.code.app.index import gitrepo

    calls: list[tuple[tuple[str, ...], float | None]] = []

    async def spy(git_dir: str, *args: str, timeout_s: float | None = None) -> str:
        calls.append((args, timeout_s))
        return f"100644 blob {'a' * 40}\tREADME.md\0"

    monkeypatch.setattr(gitrepo, "_git", spy)
    blobs = asyncio.run(gitrepo.tree_blobs_at("/x", "b" * 40, ["README.md"], timeout_s=7.0))
    assert blobs == {"README.md": "a" * 40}
    [(args, timeout_s)] = calls
    assert "-r" not in args and timeout_s == 7.0
    assert args[-2:] == ("--", ":(literal)README.md")


@pytest.mark.parametrize("wide", [False, True])
def test_a_lookup_that_exceeds_the_pathspec_budget_is_scoped(monkeypatch, wide) -> None:
    import asyncio

    from server.code.app.index import gitrepo

    calls: list[tuple[str, ...]] = []

    async def spy(git_dir: str, args: tuple[str, ...], take, *, timeout_s=None):
        calls.append(args)
        assert timeout_s == 7.0
        record = f"100644 blob {'a' * 40}\t{asked[0]}\0".encode()
        take(record[:53])
        take(record[53:] + f"100644 blob {'c' * 40}\tunrelated.py\0".encode())
        return False, 0, b""

    monkeypatch.setattr(gitrepo, "_read_until", spy)
    if wide:
        folder = "/".join(["é" * 100] * 6)
        asked = [f"d/{folder}/f{i}.py" for i in range(64)]
        scope = f"d/{folder}"
    else:
        asked = [f"d/f{i}.py" for i in range(gitrepo.TREE_PATHSPEC_MAX + 1)]
        scope = "d"
    blobs = asyncio.run(gitrepo.tree_blobs_at("/x", "b" * 40, asked, timeout_s=7.0))
    assert blobs == {asked[0]: "a" * 40}
    [args] = calls
    assert "-r" in args and args[-2:] == ("--", f":(literal){scope}")


def test_a_listing_is_scoped_to_the_directory_the_paths_share() -> None:
    """`_scope_dir` narrows to the narrowest directory holding every path asked about, cut
    back to a whole name so a partial one never excludes a path, and the root when nothing
    is shared."""
    from server.code.app.index.gitrepo import _scope_dir

    assert _scope_dir({"a/b/c.py"}) == "a/b"
    assert _scope_dir({"a/b/c.py", "a/b/d.py"}) == "a/b"
    assert _scope_dir({"a/b/c.py", "a/c/d.py"}) == "a"
    assert _scope_dir({"a/b/c.py", "a/b/d/e.py"}) == "a/b"
    assert _scope_dir({"a/c.py", "a/b/d.py"}) == "a"
    assert _scope_dir({"a1/x.py", "a10/y.py"}) == ""
    assert _scope_dir({"top.py"}) == ""
    assert _scope_dir({"a/b/c.py", "top.py"}) == ""


def test_the_commits_a_read_named_are_asked_of_the_head(tmp_path) -> None:
    """`commits_outside` is the fence's other half: the commits a row names that the head
    does not contain are another commit's rows, an ancestor is the head's own history, a
    commit the mirror does not hold is no evidence either way, and '' names nothing."""
    import asyncio
    import subprocess

    from server.code.app.index import gitrepo

    work = tmp_path / "r"
    work.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *gitrepo.UNQUOTED_PATHS, "-C", str(work), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout

    git("init", "-q", "-b", "main")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    (work / "a.py").write_text("a\n")
    git("add", "-A")
    git("commit", "-qm", "one")
    first = git("rev-parse", "HEAD").strip()
    (work / "a.py").write_text("b\n")
    git("commit", "-qam", "two")
    head = git("rev-parse", "HEAD").strip()
    git("checkout", "-q", "-b", "side", first)
    (work / "b.py").write_text("c\n")
    git("add", "-A")
    git("commit", "-qm", "side")
    side = git("rev-parse", "HEAD").strip()
    git("checkout", "-q", "main")

    run = lambda cs: asyncio.run(  # noqa: E731
        gitrepo.commits_outside(str(work / ".git"), head, cs)
    )
    assert run([head]) == set()
    assert run([first, head]) == set()
    assert run([side]) == {side}
    assert run([first, side, head]) == {side}
    assert run([]) == set()
    assert run(["", "nope"]) == set()
    # a commit the mirror does not hold is unverifiable, not evidence
    assert run(["f" * 40]) == set()


def test_ancestry_git_cannot_read_is_unknown_and_one_call_decides_the_rest(
    tmp_path, monkeypatch
) -> None:
    """A head the mirror lacks is not proof that the commits a row names are outside it:
    `commits_outside` raises, and the fence keeps the evidence it has. With a readable head
    one `rev-list` answers however many commits are asked about, so a commit outside does
    not turn into a git call per candidate."""
    import asyncio
    import subprocess

    from server.code.app.index import gitrepo

    work = tmp_path / "r"
    work.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *gitrepo.UNQUOTED_PATHS, "-C", str(work), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout

    git("init", "-q", "-b", "main")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    commits = []
    for i in range(6):
        (work / "a.py").write_text(f"{i}\n")
        git("add", "-A")
        git("commit", "-qm", str(i))
        commits.append(git("rev-parse", "HEAD").strip())
    git("checkout", "-q", "-b", "side", commits[2])
    (work / "b.py").write_text("c\n")
    git("add", "-A")
    git("commit", "-qm", "side")
    side = git("rev-parse", "HEAD").strip()
    git_dir = str(work / ".git")

    with pytest.raises(gitrepo.GitError):
        asyncio.run(gitrepo.commits_outside(git_dir, "f" * 40, commits[:3]))

    calls: list[tuple[str, ...]] = []
    revisions: list[bytes] = []
    real = gitrepo._git

    async def counting(directory: str, *args: str, **kw):
        calls.append(args)
        if args[0] == "rev-list":
            revisions.append(kw["stdin"])
        return await real(directory, *args, **kw)

    monkeypatch.setattr(gitrepo, "_git", counting)
    outside = asyncio.run(gitrepo.commits_outside(git_dir, commits[-1], [*commits, side]))
    assert outside == {side}
    assert [c[0] for c in calls].count("rev-list") == 1
    assert set(revisions[0].decode().splitlines()) == {*commits, side}
    assert not any(c[0] == "merge-base" for c in calls)


def test_the_index_must_hold_the_head_tree() -> None:
    """Every live row in scope must be a file of the head's tree: its blob is the blob
    there, and its path is in the tree at all. One direction only — a tree path with no
    live row is one the index declines to hold, so a manifest that sits under the tree is
    settled; a row above it is another commit's file. A row older than `blob_sha` is
    undecidable at a path the tree holds, and a row at a path it does not hold is not."""
    tree = {"a.py": "b" * 40, "d/b.py": "c" * 40}
    assert branch_diff._holds_tree({"a.py": ("b" * 40, "x"), "d/b.py": ("c" * 40, "y")}, tree, None)
    # a row of an older commit whose file is unchanged at the head is that head's file
    assert branch_diff._holds_tree({"a.py": ("b" * 40, "x")}, tree, None)
    # a blob that is not the head's is another commit's file
    assert not branch_diff._holds_tree(
        {"a.py": ("e" * 40, "x"), "d/b.py": ("c" * 40, "y")}, tree, None
    )
    # a row for a path the head's tree does not hold is another commit's file
    assert not branch_diff._holds_tree(
        {"a.py": ("b" * 40, "x"), "z.py": ("f" * 40, "z")}, tree, None
    )
    # a row older than its blob column cannot be told from a tree id: left to the capture
    assert branch_diff._holds_tree({"a.py": ("", ""), "d/b.py": ("c" * 40, "y")}, tree, None)
    assert not branch_diff._holds_tree({"z.py": ("", "")}, tree, None)
    # `paths` limits the comparison to an overlap's wanted set
    assert branch_diff._holds_tree({"z.py": ("f" * 40, "z")}, tree, {"a.py"})
    # a tombstone at a path the tree holds, with the blob it retired, deleted the head's file
    assert not branch_diff._holds_tree({}, tree, None, {"a.py": ("b" * 40, "x")})
    # a path the tree does not hold is a deletion the head names
    assert branch_diff._holds_tree({}, tree, None, {"z.py": ("f" * 40, "z")})
    # another blob, or none (a row older than the column), is left alone
    assert branch_diff._holds_tree({}, tree, None, {"a.py": ("e" * 40, "x")})
    assert branch_diff._holds_tree({}, tree, None, {"a.py": ("", "")})
    # `paths` limits the deleted ones too
    assert branch_diff._holds_tree({}, tree, {"d/b.py"}, {"a.py": ("b" * 40, "x")})
