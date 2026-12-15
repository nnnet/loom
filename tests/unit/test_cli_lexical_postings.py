"""`loom lexical-postings-status` and `loom lexical-postings-reset`: the state of an
org's postings, and the request that has the worker write one namespace's again.

The commands run on clickhouse-local over the production tables, with the connection
replaced by the kept database.

A defect these fail on: a reset that deletes a posting or a chunk itself, one that
writes another slot or more than one row, one accepted with no namespace or for a
namespace that holds nothing, a statistics rebuild that asks for a reset, a second
writer of the `terms_reset` slot, and a status that writes.
"""

from __future__ import annotations

import argparse
import asyncio
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import ops
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.store import chunk_terms as store
from server.memory.store import term_freq
from tests.unit import clickhouse_local
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import ROOT, ddl
from tests.unit.test_chunk_terms_view import _STORED, _chunk
from tests.unit.test_chunk_terms_worker import _db, _Kept

needs_clickhouse = pytest.mark.skipif(
    not clickhouse_local.CLICKHOUSE, reason="clickhouse binary not installed"
)
_STATE_ROWS = (
    "SELECT org, namespace, slot, value, detail, actor FROM loom.chunk_vector_state "
    "ORDER BY written_at"
)
_CHUNKS = (
    "SELECT source_uri, chunk_idx, doc_version FROM loom.chunks ORDER BY source_uri, chunk_idx"
)
_WRITES = re.compile(r"^\s*(INSERT|DELETE|ALTER|UPDATE|OPTIMIZE|TRUNCATE)\b")


def _args(command: str, **given: str) -> argparse.Namespace:
    return argparse.Namespace(cmd=command, org="o", namespace="", **given)


def _connected(monkeypatch: pytest.MonkeyPatch, ch: Any) -> list[dict[str, Any]]:
    """Run a command's body on `ch`; what each run declared of the orgs it writes."""
    declared: list[dict[str, Any]] = []

    def run(body: Any, **given: Any) -> Any:
        declared.append(given)
        return asyncio.run(body(ch))

    monkeypatch.setattr(ops, "run_connected", run)
    monkeypatch.setattr("server.embedding.get_embedder", lambda: SimpleNamespace(model_name="m"))
    return declared


def _kept(tmp_path: Path) -> _Kept:
    """A namespace of three chunks with the postings the view wrote for them."""
    ch = _db(
        tmp_path,
        after=(
            _chunk("guide", "alpha beta alpha", context="Guide"),
            _chunk("guide", "gamma delta", context="Guide", idx=1),
            _chunk("notes", "epsilon of zeta"),
        ),
    )
    ch.create(ddl("chunk_supersessions"))
    return ch


def _written(ch: _Kept) -> list[str]:
    return [sql for sql, _ in ch.sent if _WRITES.match(sql)]


@needs_clickhouse
def test_reset_writes_one_slot_and_deletes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The command writes one `terms_reset` row under the command's actor, for the org
    it declared, and no other statement that writes: the postings and the chunks are as
    they were once the row has landed. Fails when the command deletes a posting itself
    (a search that read `complete` a moment before would rank from half a namespace),
    writes a `terms` row, or writes for a namespace that holds nothing."""
    ch = _kept(tmp_path)
    declared = _connected(monkeypatch, ch)
    postings = asyncio.run(ch.query_all(_STORED))
    chunks = asyncio.run(ch.query_all(_CHUNKS))
    ch.sent.clear()

    args = _args("lexical-postings-reset")
    args.namespace = "n"
    assert ops._cmd_lexical_postings_reset(args) == 0
    assert declared == [{"orgs": ("o",)}]
    assert _written(ch) == [store.WRITE_TERMS_RESET]
    said = capsys.readouterr().out
    assert "nothing is deleted yet" in said and f"{terms.RESET_HOLD_SECONDS} s later" in said
    assert "loom lexical-postings-status --org o --namespace n" in said
    # What the reset costs a search, and for how long.
    assert "ranks from chunk text" in said and "until the worker has refilled" in said
    assert "every state" not in said

    # The row has landed: one row, of the reset slot, under the command's actor.
    assert asyncio.run(ch.query_all(_STATE_ROWS)) == [
        {
            "org": "o",
            "namespace": "n",
            "slot": terms.TERMS_RESET,
            "value": "",
            "detail": "{}",
            "actor": "process:cli:lexical-postings-reset",
        }
    ]
    assert asyncio.run(ch.query_all(_STORED)) == postings
    assert asyncio.run(ch.query_all(_CHUNKS)) == chunks
    # The worker reads it as a reset to answer.
    state = asyncio.run(store.state("o", "n", model="m", ch=ch))  # type: ignore[arg-type]
    assert state.reset > 0 and state.step(below_age_ms=10**13) == terms.STEP_RESET

    # A second request is a newer row of the same slot.
    assert ops._cmd_lexical_postings_reset(args) == 0
    again = asyncio.run(store.state("o", "n", model="m", ch=ch))  # type: ignore[arg-type]
    assert again.reset > state.reset

    # A namespace that holds no chunk and no postings gets no row.
    ch.sent.clear()
    args.namespace = "absent"
    assert ops._cmd_lexical_postings_reset(args) == 1
    assert _written(ch) == [] and "nothing to reset" in capsys.readouterr().err


def test_reset_without_a_namespace_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when the parser accepts a reset with no namespace: the command would ask
    for the postings of every namespace of the org, or of none."""
    parser = argparse.ArgumentParser(prog="loom")
    ops._add_lexical_postings_parsers(parser.add_subparsers(dest="cmd", required=True))
    # The parser requires the namespace: the command's body never runs.
    with pytest.raises(SystemExit) as refused:
        parser.parse_args(["lexical-postings-reset", "--org", "o"])
    assert refused.value.code == 2
    assert "--namespace" in capsys.readouterr().err
    args = parser.parse_args(["lexical-postings-reset", "--org", "o", "--namespace", "n"])
    assert args.func is ops._cmd_lexical_postings_reset
    # The org is required by the parser, for both commands.
    for command in ("lexical-postings-reset", "lexical-postings-status"):
        with pytest.raises(SystemExit):
            parser.parse_args([command, "--namespace", "n"])
        capsys.readouterr()


@needs_clickhouse
def test_status_prints_a_line_a_namespace_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the status writes, declares an org as written, prints another state
    or count than the store reads, or says nothing for an org that holds no document."""
    ch = _kept(tmp_path)
    declared = _connected(monkeypatch, ch)
    asyncio.run(store.request_terms_reset("o", "n", actor="process:cli:test", ch=ch))  # type: ignore[arg-type]
    ch.sent.clear()

    assert ops._cmd_lexical_postings_status(_args("lexical-postings-status")) == 0
    [line] = capsys.readouterr().out.splitlines()
    assert line.startswith(
        "o/n  none  3 of 3 chunk(s) with postings  no finished check on record  reset requested "
    )
    assert [d["org_free"].kind for d in declared] == ["read"] and _written(ch) == []
    assert [sql for sql, _ in ch.sent] == [store.ORG_POSTINGS]

    args = _args("lexical-postings-status")
    args.namespace = "absent"
    assert ops._cmd_lexical_postings_status(args) == 0
    assert capsys.readouterr().out == "o/absent holds no document chunk and no postings\n"
    assert ch.sent[-1][0] == store.POSTINGS and _written(ch) == []


def test_a_checked_namespace_prints_its_last_check() -> None:
    """Fails when the line of a checked namespace leaves out the check's time or
    counts, which say whether the last check had to repair anything."""
    from datetime import datetime

    row = {
        "namespace": "n",
        "state": "complete",
        "chunk_rows": 1_200_000,
        "rankable_chunks": 1_200_000,
        "checked_at": datetime(2026, 1, 2, 3, 4, 5, 678000),
        "filled_by_last_check": 4,
        "orphans_found_by_last_check": 2,
        "reset_requested_at": None,
    }
    assert ops._postings_line("o", row) == (
        "o/n  complete  1200000 of 1200000 chunk(s) with postings  "
        "last check 2026-01-02T03:04:05Z: filled 4, found 2 version(s) without chunks"
    )


def test_the_statistics_rebuild_writes_no_postings_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """`loom lexical-stats-rebuild` rebuilds the lexical statistics and no postings.
    Fails when it writes a row of the state table or a posting: a rebuild of the
    statistics would then delete and refill a namespace's postings."""
    ch = RecordingCH(strict=False)
    monkeypatch.setattr(ops, "run_connected", lambda body, **_declared: asyncio.run(body(ch)))
    args = argparse.Namespace(
        org="o", namespace="n", backfill=False, knowledge=True, memory=True, sessions=True
    )
    assert ops._cmd_lexical_stats_rebuild(args) == 0
    sent = [" ".join(call.sql.split()) for call in ch.calls]
    assert any("loom.chunk_term_freq" in sql for sql in sent)  # the rebuild ran
    assert not [
        sql for sql in sent if "loom.chunk_vector_state" in sql or "loom.chunk_terms" in sql
    ]
    source = Path(term_freq.__file__).read_text()
    assert "chunk_vector_state" not in source and "request_terms_reset" not in source


def _sources() -> dict[str, str]:
    return {
        str(p.relative_to(ROOT)): p.read_text() for p in sorted((ROOT / "server").rglob("*.py"))
    }


def test_only_the_reset_command_writes_the_reset_slot() -> None:
    """The `terms_reset` row is the statement core's state module renders for a row of
    one slot, its version is ClickHouse's clock, and `loom lexical-postings-reset` alone
    calls its writer. Fails on a second writer of the slot (a worker or a wire op that
    asks for a reset on its own), on a request that writes another slot of the table,
    and on a copy of the statement outside the store module. Under the Postgres authority
    the slot has its own statement in core's Postgres module, with its slot a literal, and
    only the store's reset request calls its writer."""
    sources = _sources()
    rendered = index_state.write_layered_sql("loom.chunk_vector_state", terms.TERMS_RESET)
    assert store.WRITE_TERMS_RESET == rendered
    written = rendered.split(" FROM ")[0]
    assert rendered.startswith("INSERT INTO loom.chunk_vector_state ")
    assert f", '{terms.TERMS_RESET}', " in written and "now64(3)" in rendered
    assert not any(f"'{slot}'" in written for slot in (*vi.SLOTS, terms.TERMS))
    call = re.compile(r"(?<![\w.])(?:\w+\.)*request_terms_reset\(")
    callers = {
        path
        for path, text in sources.items()
        if any(
            call.search(line) and not line.lstrip().startswith(("async def ", "def "))
            for line in text.splitlines()
        )
    }
    assert callers == {"server/cli/ops.py"}
    # One function of the command module calls it: the reset command's body.
    body = sources["server/cli/ops.py"]
    assert body.count("request_terms_reset(") == 1
    assert body.index("def _cmd_lexical_postings_reset") < body.index("request_terms_reset(")
    assert body.index("request_terms_reset(") < body.index("def _add_lexical_postings_parsers")
    # No other module names the slot, and the store names it in one statement that writes.
    # Core's Postgres module holds the same slot's statement for the Postgres authority.
    naming = {p for p, text in sources.items() if "TERMS_RESET" in text or "'terms_reset'" in text}
    assert naming == {
        "server/core/vectors/index/pg_state.py",
        "server/knowledge/domain/chunk_terms.py",
        "server/knowledge/store/chunk_terms.py",
    }
    assert sources["server/knowledge/store/chunk_terms.py"].count("WRITE_TERMS_RESET") == 2
    written = pg_state.WRITE_TERMS_RESET.split(" FROM ")[0]
    assert f", '{terms.TERMS_RESET}', " in written
    assert "clock_timestamp()" in pg_state.WRITE_TERMS_RESET
    assert not any(f"'{slot}'" in written for slot in (*vi.SLOTS, terms.TERMS))
    # Postgres's writer of the slot is called by the store's reset request alone.
    reset = re.compile(r"(?<![\w.])(?:\w+\.)*write_terms_reset\(")
    assert {
        path
        for path, text in sources.items()
        if any(
            reset.search(line) and not line.lstrip().startswith(("async def ", "def "))
            for line in text.splitlines()
        )
    } == {"server/knowledge/store/chunk_terms.py"}
