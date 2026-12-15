"""What an intent records and how other runs' rows meet it: paths are made
repository-relative, lockfiles, generated and vendored files are never recorded, and
each overlap gets its kind and direction, ranked the most specific first."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from server.tasks.domain.intents import (
    LOCKFILES,
    IntentHit,
    Mine,
    OverlapPair,
    classify,
    excluded,
    from_code_index,
    normal_path,
    normal_symbol,
    rank,
)

T0 = datetime(2026, 12, 1, 12, 0, 0)
REPO, MEMBER = "aaaaaaaaaa", "bbbbbbbbbb"
OTHER = ("ns", "r2")


@pytest.mark.parametrize(
    ("raw", "want"),
    [
        ("src/a.py", "src/a.py"),
        ("/src/a.py", "src/a.py"),
        ("./src//./a.py", "src/a.py"),
        ("src\\pkg\\a.py", "src/pkg/a.py"),
        ("  src/a.py  ", "src/a.py"),
        ("", None),
        ("./", None),
        ("src/../etc/passwd", None),
        ("C:/repo/a.py", None),
        ("c:\\repo\\a.py", None),
        # A control character: a terminal escape, a tab, a line break, a C1 control.
        ("src/a\x1b]8;;https://x.io\x07.py", None),
        ("src/a\tb.py", None),
        ("src/a.py\nsrc/b.py", None),
        ("src/a\x9b.py", None),
    ],
)
def test_a_path_is_repository_relative_or_refused(raw: str, want: str | None) -> None:
    assert normal_path(raw) == want


@pytest.mark.parametrize(
    ("raw", "want"),
    [
        ("billing.models.Invoice", "billing.models.Invoice"),
        ("  pkg.f\n", "pkg.f"),
        ("", None),
        ("   ", None),
        ("pkg.\x1b[31mf", None),
        ("pkg.f\x00", None),
        ("pkg.f\nother", None),
    ],
)
def test_a_symbol_is_stripped_or_refused(raw: str, want: str | None) -> None:
    assert normal_symbol(raw) == want


@pytest.mark.parametrize(
    ("path", "want"),
    [
        ("package-lock.json", True),
        ("web/yarn.lock", True),
        ("svc/go.sum", True),
        ("uv.lock", True),
        ("gen/api_pb2.py", True),
        ("vendor/lib/x.go", True),
        ("src/lock.py", False),
        ("src/app.py", False),
    ],
)
def test_lockfiles_generated_and_vendored_files_are_excluded(path: str, want: bool) -> None:
    def generated(p: str) -> bool:
        return p.startswith("gen/")

    def vendored(p: str) -> bool:
        return p.startswith("vendor/")

    assert excluded(path, generated=generated, vendored=vendored) is want


@pytest.mark.parametrize(
    ("kind", "path", "want"),
    [
        ("radius", "src/a.py", True),
        ("symbol", "src/a.py", True),
        ("symbol", "", False),
        ("path", "src/a.py", False),
    ],
)
def test_callers_and_placed_symbols_come_only_from_the_code_index(
    kind: str, path: str, want: bool
) -> None:
    assert from_code_index(kind, path) is want


@pytest.mark.parametrize("name", sorted(LOCKFILES))
def test_every_lockfile_is_excluded_wherever_it_is(name: str) -> None:
    def never(p: str) -> bool:
        return False

    assert excluded(name, generated=never, vendored=never)
    assert excluded(f"svc/web/{name}", generated=never, vendored=never)
    assert not excluded(f"svc/{name}.md", generated=never, vendored=never)


def _hit(
    path: str,
    symbol: str = "",
    kind: str = "path",
    *,
    repo: str = REPO,
    run: tuple[str, str] = OTHER,
    seen: datetime = T0,
) -> IntentHit:
    return IntentHit(repo, path, symbol, run[0], run[1], kind, seen)


def _kinds(pairs: list[OverlapPair]) -> list[tuple[str, str, str, str, str]]:
    return [(p.kind, p.direction, p.path, p.symbol, p.their_path) for p in pairs]


def test_the_same_file_is_a_same_path_overlap() -> None:
    mine = Mine(paths=frozenset({(REPO, "src/a.py")}))
    assert _kinds(classify(mine, [_hit("src/a.py")])) == [
        ("same_path", "", "src/a.py", "", "src/a.py")
    ]


def test_the_same_path_in_another_repository_is_another_file() -> None:
    mine = Mine(paths=frozenset({(REPO, "src/a.py")}))
    assert classify(mine, [_hit("src/a.py", repo=MEMBER)]) == []


def test_a_symbol_the_caller_changes_is_a_same_symbol_overlap_wherever_it_is() -> None:
    mine = Mine(paths=frozenset({(REPO, "src/a.py")}), symbols=frozenset({(REPO, "pkg.f")}))
    hits = [
        _hit("src/a.py", "pkg.f", "symbol", run=("ns", "ra")),
        _hit("src/b.py", "pkg.f", "symbol", run=("ns", "rb")),
        _hit("", "pkg.f", "symbol", run=("ns", "rc")),
    ]
    assert _kinds(classify(mine, hits)) == [
        ("same_symbol", "", "src/a.py", "pkg.f", "src/a.py"),
        ("same_symbol", "", "src/b.py", "pkg.f", "src/b.py"),
        ("same_symbol", "", "", "pkg.f", ""),
    ]


def test_a_runs_symbol_with_and_without_a_file_is_one_overlap_at_its_file() -> None:
    """The other run recorded the symbol with no file (its radius read missed the
    deadline) and later at its file: one `same_symbol`, at the file, even when the row
    with no file was seen last. With no row at a file, the most recently seen is kept."""
    mine = Mine(def_paths=frozenset({(REPO, "src/a.py")}), symbols=frozenset({(REPO, "pkg.f")}))
    later = T0 + timedelta(minutes=5)
    for hits in (
        [_hit("", "pkg.f", "symbol", seen=later), _hit("src/a.py", "pkg.f", "symbol")],
        [_hit("src/a.py", "pkg.f", "symbol"), _hit("", "pkg.f", "symbol", seen=later)],
    ):
        assert _kinds(classify(mine, hits)) == [
            ("same_symbol", "", "src/a.py", "pkg.f", "src/a.py")
        ]
    moved = [_hit("src/a.py", "pkg.f", "symbol"), _hit("src/b.py", "pkg.f", "symbol", seen=later)]
    assert _kinds(classify(mine, moved)) == [("same_symbol", "", "src/b.py", "pkg.f", "src/b.py")]


def test_a_runs_symbol_at_two_files_seen_at_once_is_one_overlap_at_the_first_file() -> None:
    """A board ranks each of the other run's rows at its last activity, so its rows of one
    symbol tie: the overlap is at the first file by name, in whatever order they come."""
    mine = Mine(symbols=frozenset({(REPO, "pkg.f")}))
    hits = [_hit("src/b.py", "pkg.f", "symbol"), _hit("src/a.py", "pkg.f", "symbol")]
    for ordered in (hits, hits[::-1]):
        assert _kinds(classify(mine, ordered)) == [
            ("same_symbol", "", "src/a.py", "pkg.f", "src/a.py")
        ]


def test_another_symbol_in_a_file_the_caller_changes_is_a_same_path_overlap() -> None:
    mine = Mine(def_paths=frozenset({(REPO, "src/a.py")}), symbols=frozenset({(REPO, "pkg.f")}))
    assert _kinds(classify(mine, [_hit("src/a.py", "pkg.g", "symbol")])) == [
        ("same_path", "", "src/a.py", "", "src/a.py")
    ]


def test_a_file_meets_once_at_its_most_recently_seen_row() -> None:
    """The other run's path row and its symbol rows on one file are one `same_path`, and
    one `called_by` per symbol of mine the file calls."""
    mine = Mine(
        paths=frozenset({(REPO, "src/a.py")}),
        symbols=frozenset({(REPO, "pkg.f")}),
        caller_paths={(REPO, "src/use.py"): frozenset({"pkg.f"})},
    )
    newest = T0 + timedelta(minutes=5)
    hits = [
        _hit("src/a.py"),
        *(_hit("src/a.py", f"pkg.g{i}", "symbol") for i in range(25)),
        _hit("src/a.py", "pkg.h", "symbol", seen=newest),
        _hit("src/use.py"),
        _hit("src/use.py", "pkg.u", "symbol"),
    ]
    pairs = classify(mine, hits)
    assert sorted(_kinds(pairs)) == [
        ("radius", "called_by", "", "pkg.f", "src/use.py"),
        ("same_path", "", "src/a.py", "", "src/a.py"),
    ]
    assert next(p for p in pairs if p.kind == "same_path").seen == newest


def test_the_other_runs_caller_row_on_my_file_says_my_file_calls_its_symbol() -> None:
    mine = Mine(paths=frozenset({(REPO, "src/caller.py")}))
    hit = _hit("src/caller.py", "pkg.f", "radius")
    assert _kinds(classify(mine, [hit])) == [
        ("radius", "calls", "src/caller.py", "pkg.f", "src/caller.py")
    ]


def test_a_caller_row_keyed_by_another_repository_is_not_on_my_file() -> None:
    mine = Mine(paths=frozenset({(REPO, "src/caller.py")}))
    assert classify(mine, [_hit("src/caller.py", "pkg.f", "radius", repo=MEMBER)]) == []


def test_a_file_that_calls_my_symbol_says_it_is_called_by_the_other_run() -> None:
    mine = Mine(
        symbols=frozenset({(REPO, "pkg.f"), (REPO, "pkg.g")}),
        caller_paths={(MEMBER, "svc/use.py"): frozenset({"pkg.g", "pkg.f"})},
    )
    pairs = classify(mine, [_hit("svc/use.py", repo=MEMBER)])
    assert _kinds(pairs) == [
        ("radius", "called_by", "", "pkg.f", "svc/use.py"),
        ("radius", "called_by", "", "pkg.g", "svc/use.py"),
    ]


def test_an_unresolved_symbol_on_both_sides_is_a_same_symbol_overlap() -> None:
    mine = Mine(symbols=frozenset({(REPO, "pkg.f")}))
    assert _kinds(classify(mine, [_hit("", "pkg.f", "symbol")])) == [
        ("same_symbol", "", "", "pkg.f", "")
    ]


def test_the_same_name_in_another_repository_is_another_symbol() -> None:
    mine = Mine(symbols=frozenset({(REPO, "main")}))
    hits = [
        _hit("cmd/main.go", "main", "symbol", repo=MEMBER),
        _hit("", "main", "symbol", repo=MEMBER),
    ]
    assert classify(mine, hits) == []


def test_a_radius_row_against_my_radius_is_no_overlap() -> None:
    mine = Mine(caller_paths={(REPO, "src/use.py"): frozenset({"pkg.f"})})
    assert classify(mine, [_hit("src/use.py", "pkg.h", "radius")]) == []


def test_rank_puts_symbols_then_radius_then_paths_and_the_newest_first() -> None:
    mine = Mine(
        paths=frozenset({(REPO, "a.py"), (REPO, "b.py")}),
        symbols=frozenset({(REPO, "pkg.f")}),
        caller_paths={(REPO, "c.py"): frozenset({"pkg.f"})},
    )
    hits = [
        _hit("a.py", seen=T0, run=("ns", "ra")),
        _hit("b.py", seen=T0 + timedelta(seconds=5), run=("ns", "rb")),
        _hit("c.py", seen=T0, run=("ns", "rc")),
        _hit("", "pkg.f", "symbol", seen=T0 - timedelta(hours=1), run=("ns", "rd")),
    ]
    ranked = rank(classify(mine, hits))
    assert [(p.kind, p.their_path) for p in ranked] == [
        ("same_symbol", ""),
        ("radius", "c.py"),
        ("same_path", "b.py"),
        ("same_path", "a.py"),
    ]


def test_rank_lists_each_runs_closest_overlap_before_any_runs_next() -> None:
    mine = Mine(
        paths=frozenset({(REPO, "a.py"), (REPO, "b.py")}),
        symbols=frozenset({(REPO, "pkg.f")}),
        caller_paths={(REPO, "c.py"): frozenset({"pkg.f"})},
    )
    many, one = ("ns", "many"), ("ns", "one")
    hits = [
        _hit("", "pkg.f", "symbol", run=many),
        _hit("c.py", run=many),
        _hit("a.py", run=many),
        _hit("b.py", seen=T0 - timedelta(hours=1), run=one),
    ]
    ranked = rank(classify(mine, hits))
    assert [(p.other, p.kind) for p in ranked] == [
        (many, "same_symbol"),
        (one, "same_path"),
        (many, "radius"),
        (many, "same_path"),
    ]


def test_rank_orders_equal_pairs_one_way() -> None:
    mine = Mine(paths=frozenset({(REPO, "a.py")}))
    hits = [_hit("a.py", run=("ns", r)) for r in ("r9", "r1", "r5")]
    assert [p.other[1] for p in rank(classify(mine, hits))] == ["r1", "r5", "r9"]
    assert rank(classify(mine, hits)) == rank(classify(mine, reversed(hits)))
