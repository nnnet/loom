"""memory.for_file — memories anchored to a file, rendered for a pre-edit hook.

A stored reference names the requested path as that path, a tail of it or an
absolute path ending in it; constraints sort first; the rendered block respects the token budget
and says how many it left out; every caller value is a bound parameter.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any

import pytest

from server.memory.api.models_for_file import MemoryForFileInput
from server.memory.app import for_file as mff
from server.memory.domain import code_change, served_label
from server.memory.domain.fact_scope import ServeLine


class _CH:
    def __init__(self, rows: list[dict[str, Any]]):
        self.rows = rows
        self.sql = ""
        self.params: dict[str, Any] = {}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        self.sql = sql
        self.params = params or {}
        return self.rows


def _row(key: str, value: str, **over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "memory_id": f"id-{key}",
        "memory_key": key,
        "memory_type": "semantic",
        "value": value,
        "tags": [],
        "confidence": 1.0,
        "pinned": 0,
        "status": "active",
        "agent": "claude-code",
        "updated_at": datetime(2026, 9, 11, 12, 0),
        # its first write: the day a line prints beside a code state
        "created_at": datetime(2026, 3, 2, 9, 0),
        "matched_files": ["src/a.cpp"],
    }
    base.update(over)
    return base


@pytest.mark.asyncio
async def test_the_path_is_bound_and_a_stored_reference_is_compared_with_the_whole_of_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH([])
    monkeypatch.setattr(mff, "get_client", lambda: ch)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(
            org="o", namespace="ns", path="./src/Storages/MergeTreeData.cpp", tags=["project:ch"]
        )
    )
    assert out.total == 0 and out.rendered == "" and out.hits == []
    assert ch.params["p"] == "src/Storages/MergeTreeData.cpp"
    assert ch.params["tags"] == ["project:ch"] and ch.params["lim"] == 8
    assert ch.params["statuses"] == ["active", "conflicted"]
    # the stored reference is the path, a tail of it (a bare name, `dir/name`), or an
    # absolute path ending in it; the file's name alone is never compared
    assert "f = {p:String} OR endsWith({p:String}, concat('/', f))" in ch.sql
    assert "startsWith(f, '/') AND position({p:String}, '/') > 0" in ch.sql
    assert "endsWith(f, concat('/', {p:String}))" in ch.sql
    assert "b" not in ch.params and "{b:String}" not in ch.sql
    # the files[] facet is the one route to a file
    assert "arrayExists(f ->" in ch.sql
    # constraints first
    assert "ORDER BY has(tags, 'constraint') DESC, pinned DESC, confidence DESC" in ch.sql
    # no interpolation of caller values into SQL text
    assert "MergeTreeData" not in ch.sql and "project:ch" not in ch.sql
    # an expired row is never served, and a credential is never pushed into a prompt
    assert "(expires_at IS NULL OR expires_at > now())" in ch.sql
    assert "sensitivity != 'high'" in ch.sql
    # the attestation columns and the cut flag the verification state is derived from
    for column in ("verified_by", "verified_sha256", "content_sha256"):
        assert column in ch.sql
    assert ch.params["full_values"] == 0
    assert (
        f"({{full_values:UInt8}} = 0 AND value_len > {mff._READ_BYTES}) AS value_truncated"
        in ch.sql
    )
    # a decision or constraint is read up to the ceiling, every other row up to 600 bytes
    assert ch.params["whole_bytes"] == 1500 * mff.CHARS_PER_TOKEN * 12
    assert "if((memory_type = 'decision' OR hasAny(tags, ['decision', 'constraint']))" in ch.sql


@pytest.mark.asyncio
async def test_hits_carry_their_matched_files_and_render_within_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _row(
            "never_allocate_here",
            "Do not call allocate() in this file; the arena owns it.",
            tags=["constraint", "memory"],
            pinned=1,
        ),
        _row("mergetree_data_history", "x" * 900, matched_files=["a.cpp"]),
        _row("third", "Third fact about the file.", matched_files=["MergeTreeData.cpp"]),
    ]
    ch = _CH(rows)
    monkeypatch.setattr(mff, "get_client", lambda: ch)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", token_budget=60)
    )
    assert out.total == 3
    assert out.hits[0].matched_files == ["src/a.cpp"]
    assert out.hits[1].matched_files == ["a.cpp"] and out.hits[1].pinned is False
    assert out.hits[2].matched_files == ["MergeTreeData.cpp"]
    assert out.rendered.startswith("Loom: 3 memories anchored to src/a.cpp")
    assert "- never_allocate_here [constraint] (pinned): Do not call allocate()" in out.rendered
    assert out.truncated is True
    assert 'more; memory.for_file(path="src/a.cpp") lists them.' in out.rendered
    # the constraint prints outside the budget; the other rows fit inside it
    constraint = out.rendered.splitlines()[1]
    assert len(out.rendered) - len(constraint) - 1 <= 60 * mff.CHARS_PER_TOKEN
    assert "- third: Third fact about the file." in out.rendered
    # The hit carries the stored value whole; only the rendered block is cut.
    assert out.hits[1].value == "x" * 900
    assert all(len(line) <= mff._LINE_CHARS + 80 for line in out.rendered.splitlines())
    # `printed` names the rows `rendered` prints, not every hit, each with its line there
    assert [(p.namespace, p.memory_key) for p in out.printed] == [
        ("ns", "never_allocate_here"),
        ("ns", "third"),
    ]
    assert [p.line for p in out.printed] == out.rendered.splitlines()[1:3]
    assert "- mergetree_data_history" not in out.rendered


@pytest.mark.asyncio
async def test_printed_names_each_row_of_the_block_with_its_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reader that was already given a row's line takes it out of `rendered`: a row of
    the request's namespace, a team row and a row the caller wrote in another namespace
    are each named with the line the block prints, and a row left out is not named. A
    team row, a decision and a constraint are `binding`: the reader leaves those in."""
    team = _row(
        "rules/a/lock",
        json.dumps("Keep the lock order."),
        namespace="code-x",
        actor="human:alice",
    )
    mine = _row("style", json.dumps("Two spaces."), namespace="ns", tags=["constraint"])
    lesson = _row("lesson", json.dumps("The loader reads rows in batches."), namespace="ns")
    history = _row("history", json.dumps("x" * 900), namespace="ns")
    elsewhere = _row("fix", json.dumps("Reads the flag first."), namespace="records", own=True)

    async def merged(*_: Any, **__: Any) -> tuple[list[dict[str, Any]], bool, int]:
        return [mine, team, lesson, history], False, 0

    async def others(*_: Any) -> tuple[list[dict[str, Any]], int]:
        return [elsewhere], 0

    monkeypatch.setattr(mff, "_merged_rows", merged)
    monkeypatch.setattr(mff, "_own_rows", others)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(
            org="o",
            namespace="ns",
            path="src/a.cpp",
            token_budget=130,
            extra_namespaces=["code-x"],
        )
    )
    assert [(p.namespace, p.memory_key, p.binding) for p in out.printed] == [
        ("ns", "style", True),
        ("code-x", "rules/a/lock", True),
        ("ns", "lesson", False),
        ("records", "fix", False),
    ]
    lines = out.rendered.splitlines()
    rows = [p.line for p in out.printed]
    assert rows[0] == "- style [constraint]: Two spaces."
    assert rows[1].startswith("- Team rule (by alice") and rows[1].endswith("[id: rules/a/lock]")
    assert rows[2] == "- lesson: The loader reads rows in batches."
    assert rows[3] == '- fix (namespace "records"): Reads the flag first.'
    # each is a line of the block, in the block's order, and what is left without them
    # is the header and the footers
    assert [line for line in lines if line in rows] == rows
    rest = [line for line in lines if line not in rows]
    assert rest[0] == "Loom: 5 memories anchored to src/a.cpp — read before editing:"
    assert rest[1] == '- … 1 more; memory.for_file(path="src/a.cpp") lists them.'
    assert rest[2].startswith("- A team rule wrong or outdated? ") and len(rest) == 3
    assert out.model_dump()["printed"][2] == {
        "namespace": "ns",
        "memory_key": "lesson",
        "line": "- lesson: The loader reads rows in batches.",
        "binding": False,
    }


def test_render_block_folds_a_value_to_one_capped_line() -> None:
    value = "first line\nsecond line " + "y" * 600
    text, _, truncated = mff.render_block("a.py", [_row("long", value)], 10_000)
    (line,) = text.splitlines()[1:]
    assert truncated is False
    assert line.startswith("- long: first line second line ")
    assert len(line) <= len("- long: ") + mff._LINE_CHARS


def test_render_block_singular_and_empty() -> None:
    text, tokens, truncated = mff.render_block("x.py", [], 300)
    assert (text, tokens, truncated) == ("", 0, False)
    text, tokens, truncated = mff.render_block(
        "x.py", [{"memory_key": "k", "value": "v", "tags": [], "pinned": False}], 300
    )
    assert text == "Loom: 1 memory anchored to x.py — read before editing:\n- k: v"
    assert truncated is False and tokens == (len(text) + 3) // 4


def test_registered_read_only_and_callable_by_name() -> None:
    from server.operations import toolsets
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_descriptions

    op = OPERATIONS_BY_NAME["memory.for_file"]
    assert op.required_role.name == "VIEWER" and op.idempotent and op.audit is False
    assert "memory.for_file" not in toolsets._MCP_HIDDEN_OPS
    assert (
        "before editing" in mcp_descriptions.TOOL_DESCRIPTIONS["memory.for_file"].lower()
        or "before an edit" in mcp_descriptions.TOOL_DESCRIPTIONS["memory.for_file"].lower()
    )


@pytest.mark.asyncio
async def test_a_hot_files_links_are_bound_in_slices_and_the_best_of_all_are_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import uuid

    linked = {str(uuid.UUID(int=i)): [{"state": "fresh"}] for i in range(5000)}
    bound: list[list[str]] = []
    file_scans = 0

    class _Sliced:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None):
            nonlocal file_scans
            if "arrayExists(f ->" in sql:
                file_scans += 1
                assert "linked" not in (params or {})
                return [_row("named", "v", confidence=0.99)]
            part = (params or {})["linked"]
            bound.append(part)
            # each slice's own best, one stronger the later the slice
            return [_row(f"k{len(bound)}", "v", memory_id=part[0], confidence=len(bound) / 10)]

    monkeypatch.setattr(mff, "get_client", lambda: _Sliced())
    request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", top_k=3)

    async def links() -> dict[str, list[str]]:
        return linked

    task = asyncio.ensure_future(links())
    rows = await mff._rows_for(request, "ns", "src/a.cpp", [], task, line=ServeLine())
    assert file_scans == 1  # the files match runs once, not once per slice
    assert len(bound) > 1 and sorted(m for part in bound for m in part) == sorted(linked)
    assert [r["memory_key"] for r in rows] == ["named", f"k{len(bound)}", f"k{len(bound) - 1}"]


@pytest.mark.asyncio
async def test_a_link_read_that_fails_leaves_the_file_match_standing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import code_link_reads as app_reads
    from server.memory.store import code_links as store_links

    async def one_link(*a: Any, **k: Any) -> list[dict[str, Any]]:
        return [{"memory_id": "m", "code_namespace": "code-a", "state": "fresh"}]

    async def down(*a: Any, **k: Any) -> Any:
        raise ConnectionError("clickhouse")

    monkeypatch.setattr(store_links, "for_paths", one_link)
    monkeypatch.setattr(app_reads, "current_links", down)
    monkeypatch.setattr("server.code.app.memory_links.trunk_namespace", lambda org, ns: "code-a")
    request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", extra_namespaces=["x"])
    # a failed read is told apart from no links: the caller learns a row may be missing
    assert await mff._linked(request, "src/a.cpp", ["ns"]) is None


@pytest.mark.asyncio
async def test_links_are_read_from_the_repository_the_first_repo_tag_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from server.code.app import memory_links
    from server.code.domain.index.remote import repo_tag
    from server.memory.store import code_links as store_links

    # A fork and its upstream, both configured in the org, the fork first.
    remotes = {"fork": "https://github.com/someone/app", "upstream": "https://github.com/acme/app"}
    repos = [
        SimpleNamespace(org="o", namespace=f"code-{name}", git_remote=remote, repo="")
        for name, remote in remotes.items()
    ]
    read: list[list[str]] = []

    async def no_links(org: str, trunks: list[str], *a: Any, **k: Any) -> list[dict[str, Any]]:
        read.append(trunks)
        return []

    monkeypatch.setattr(memory_links, "configured_repos", lambda: repos)
    monkeypatch.setattr(memory_links, "trunk_namespace", lambda org, ns: ns)
    monkeypatch.setattr(store_links, "for_paths", no_links)
    fork, upstream = (repo_tag(r) for r in remotes.values())
    # The plugins send the checkout's own repository first, then its other remotes.
    for tags in ([upstream, fork], [fork, upstream], ["project:app", upstream, fork]):
        request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", tags=tags)
        assert await mff._linked(request, "src/a.cpp", ["ns"]) == {}
    assert read == [["code-upstream"], ["code-fork"], ["code-upstream"]]
    # A first repository that is not configured has no links, whatever the next one is.
    unknown = MemoryForFileInput(
        org="o", namespace="ns", path="src/a.cpp", tags=["repo:0000000000", upstream]
    )
    assert await mff._linked(unknown, "src/a.cpp", ["ns"]) == {} and len(read) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("links_fail", [True, False])
async def test_listing_rows_says_when_the_links_read_failed_and_keeps_the_file_match(
    monkeypatch: pytest.MonkeyPatch, links_fail: bool
) -> None:
    from server.memory.app import code_link_reads as app_reads
    from server.memory.store import code_links as store_links
    from tests.unit.ch_fake import RecordingCH

    row = _row("design/spill", '"Decided X."', memory_type="decision", tags=["decision"])
    ch = RecordingCH().on("FROM loom.memory FINAL", [row])
    ch.install(monkeypatch, "server.memory.app.for_file")

    async def one_link(*a: Any, **k: Any) -> list[dict[str, Any]]:
        return [{"memory_id": "id-design/spill", "code_namespace": "code-a", "state": "fresh"}]

    async def current(org: str, links: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if links_fail:
            raise ConnectionError("clickhouse")
        return links

    async def readable(org: str, nss: set[str]) -> set[str]:
        return set(nss)

    monkeypatch.setattr(store_links, "for_paths", one_link)
    monkeypatch.setattr(app_reads, "current_links", current)
    monkeypatch.setattr(app_reads, "readable_namespaces", readable)
    monkeypatch.setattr("server.code.app.memory_links.trunk_namespace", lambda org, ns: "code-a")
    request = MemoryForFileInput(
        org="o", namespace="code-a", path="src/a.cpp", extra_namespaces=["code-a"]
    )
    rows, skipped = await mff.listing_rows(request)
    assert skipped is links_fail
    # the files match stands either way, with its memory_id; the link adds its state
    assert [(r["memory_id"], r["memory_key"]) for r in rows] == [
        ("id-design/spill", "design/spill")
    ]
    assert rows[0]["code_state"] == ("" if links_fail else "fresh")


# --- decision rows ------------------------------------------------------------

_NOW = datetime(2026, 9, 25, 12, 0)
_SOURCE = "knowledge:design-docs/spilling.pdf#Slide 2 > Final distinct"


def _decision(key: str, value: str = "Decided X because Y.", **over: Any) -> dict[str, Any]:
    """A decision row as `loom.memory` holds it: the value JSON-encoded."""
    value = json.dumps(value)
    fields: dict[str, Any] = {
        "memory_type": "decision",
        "tags": ["decision"],
        "pinned": True,
        "namespace": "code-repo",
        "actor": "human:alice",
        "updated_at": datetime(2026, 9, 22, 12, 0),
        "source_resource_id": _SOURCE,
    }
    return _row(key, value, **(fields | over))


def _lines(hits: list[dict[str, Any]]) -> list[str]:
    text, _, _ = mff.render_block("src/a.cpp", hits, 10_000, home="me", now=_NOW)
    return text.splitlines()


def test_a_team_decision_is_headed_decision_and_names_its_source() -> None:
    assert _lines([_decision("design/spill")])[1] == (
        "- Decision (by alice, 3 days ago) (pinned): Decided X because Y."
        f" — source: {_SOURCE} [id: design/spill]"
    )


def test_a_long_decision_prints_whole_with_its_source() -> None:
    statement = "Spill to disk. Decided " + "z" * 900 + " because memory is bounded. Rejected: a."
    line = _lines([_decision("design/long", statement)])[1]
    assert line.endswith(f": {statement} — source: {_SOURCE} [id: design/long]")
    assert "…" not in line


def test_a_long_constraint_prints_whole() -> None:
    rule = _row("rules/r", json.dumps("Keep " + "q" * 500 + "."), tags=["constraint"])
    assert _lines([rule])[1] == "- rules/r [constraint]: Keep " + "q" * 500 + "."


def test_a_decision_without_a_source_has_no_suffix() -> None:
    line = _lines([_decision("design/bare", source_resource_id="")])[1]
    assert line.endswith("Decided X because Y. [id: design/bare]") and "source:" not in line


def test_an_unpinned_decision_has_no_status_note_in_either_namespace() -> None:
    team, own = _lines(
        [_decision("design/a", pinned=False), _decision("design/b", pinned=0, namespace="me")]
    )[1:3]
    assert team.startswith("- Decision (by alice, 3 days ago): ")
    assert own == f"- design/b [decision]: Decided X because Y. — source: {_SOURCE}"


def test_an_extracted_decision_is_served_as_it_is() -> None:
    # What `loom decisions extract` writes: unpinned, unattested, by its own agent.
    row = _decision("design/x", pinned=False, agent="loom-decisions", actor="process:cli:decisions")
    assert _lines([row])[1] == (
        f"- Decision (by cli:decisions, 3 days ago): Decided X because Y. — source: {_SOURCE} "
        "[id: design/x]"
    )


def _read_back(source_class: str, tags: list[str]) -> dict[str, Any]:
    """A decision read back from a merged PR description, undecided, at its PR citation."""
    return _row(
        "decision:abc",
        json.dumps("Proposed retry with backoff because a fixed delay overloaded the store."),
        memory_type="decision",
        tags=tags,
        pinned=0,
        namespace="code-repo",
        agent="loom-decisions",
        actor="worker:code-pr-decisions",
        source_class=source_class,
        source_resource_id="pr:github.com/acme/shop#7",
        updated_at=datetime(2026, 9, 22, 12),
    )


def test_an_external_read_back_row_names_its_author_unverified() -> None:
    tagged = ["decision", "decision:proposed", "source-kind:pr_description"]
    unverified = "(undecided, from an unverified PR author) Retry with backoff"
    text, _, _ = mff.render_block(
        "src/a.cpp", [_read_back("external", tagged)], 10_000, home="me", now=_NOW
    )
    assert f"): {unverified}" in text
    assert served_label.UNVERIFIED_PR_PART in text
    for row in (_read_back("derived", tagged), _read_back("external", tagged[:2])):
        text, _, _ = mff.render_block("src/a.cpp", [row], 10_000, home="me", now=_NOW)
        assert "): (undecided) Retry with backoff" in text
        assert served_label.UNVERIFIED_PR_PART not in text


def test_a_row_that_is_not_a_decision_gets_no_decision_marks() -> None:
    # No head or source; its value is printed as text like every row's.
    rule = _decision("rules/r", "Keep 64.", memory_type="semantic", tags=["constraint"])
    note = _row("note", json.dumps("Mine."), source_resource_id=_SOURCE, namespace="me")
    assert _lines([rule, note])[1:3] == [
        "- Team rule (by alice, 3 days ago) [constraint] (pinned): Keep 64. [id: rules/r]",
        "- note: Mine.",
    ]


def test_decisions_do_not_count_against_the_token_budget() -> None:
    decisions = [_decision(f"design/{i}", "w" * 300) for i in range(3)]
    notes = [_row(f"note/{i}", json.dumps("n" * 150), namespace="me") for i in range(4)]
    text, _, truncated = mff.render_block("src/a.cpp", decisions + notes, 100, home="me", now=_NOW)
    lines = text.splitlines()
    # every decision prints whole, the notes take the budget, and the rest are counted
    assert all(f"[id: design/{i}]" in text for i in range(3))
    budgeted = [ln for ln in lines if not ln.startswith("- Decision")]
    assert truncated is True and len(budgeted) - 3 < len(notes)
    assert "- … " in lines[-2] and "lists them." in lines[-2]
    assert sum(len(ln) + 1 for ln in budgeted) - 1 <= 100 * mff.CHARS_PER_TOKEN


def test_decisions_past_the_ceiling_are_left_out_and_named(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 250)
    hits = [_decision(f"design/{i}", "w" * 300) for i in range(5)]
    own = _decision("design/own", "w" * 300, namespace="me")
    text, _, truncated = mff.render_block("src/a.cpp", [*hits, own], 300, home="me", now=_NOW)
    lines = text.splitlines()
    shown = [ln for ln in lines if ln.startswith("- Decision")]
    assert truncated is True and len(shown) == 2
    assert sum(len(ln) + 1 for ln in shown) <= 250 * mff.CHARS_PER_TOKEN
    assert lines[-2] == (
        "- … 4 more decisions or constraints left out to keep this block short; memory.get on "
        'the key reads each, or loom_search: design/2 (namespace "code-repo"), design/3 '
        '(namespace "code-repo"), design/4 (namespace "code-repo"), design/own.'
    )


@pytest.mark.asyncio
async def test_the_ceiling_is_read_from_its_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "memory_for_file_whole_tokens", 100)
    ch = _CH([_decision(f"design/{i}", "w" * 200, namespace=None) for i in range(2)])
    monkeypatch.setattr(mff, "get_client", lambda: ch)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    # the read limit and the render share the setting: one 200-character decision fits
    assert ch.params["whole_bytes"] == 400 * 12
    assert out.truncated is True and out.rendered.splitlines()[-1].endswith(": design/1.")


class _CuttingCH(_CH):
    """Applies the select's per-row read limit as ClickHouse would, on the stored bytes."""

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        await super().query_all(sql, params)
        out = []
        for r in self.rows:
            whole = mff._is_whole(r)
            limit = self.params["whole_bytes"] if whole else mff._VALUE_BYTES
            stored = r["value"].encode()
            out.append(
                r | {"value": stored[:limit].decode(), "value_truncated": len(stored) > limit}
            )
        return out


@pytest.mark.asyncio
async def test_an_escaped_constraint_under_the_ceiling_prints_whole(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    # 300 characters, stored as 1,800 bytes of escapes: past the ceiling's 400 characters
    # in bytes, inside it as printed.
    monkeypatch.setattr(settings, "memory_for_file_whole_tokens", 100)
    text = "决" * 300
    rule = _row("rules/zh", json.dumps(text), tags=["constraint"])
    assert len(rule["value"]) > 100 * mff.CHARS_PER_TOKEN
    monkeypatch.setattr(mff, "get_client", lambda: _CuttingCH([rule]))
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert out.truncated is False
    assert out.rendered.splitlines()[1] == f"- rules/zh [constraint]: {text}"


@pytest.mark.asyncio
async def test_an_emoji_constraint_under_the_ceiling_prints_whole(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    # 300 emoji, each an escaped surrogate pair of 12 stored bytes.
    monkeypatch.setattr(settings, "memory_for_file_whole_tokens", 100)
    text = "😀" * 300
    rule = _row("rules/emoji", json.dumps(text), tags=["constraint"])
    assert len(rule["value"]) > 300 * 6 * 1.9
    monkeypatch.setattr(mff, "get_client", lambda: _CuttingCH([rule]))
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert out.truncated is False
    assert out.rendered.splitlines()[1] == f"- rules/emoji [constraint]: {text}"


def test_a_more_line_from_a_left_out_constraint_fits_the_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    # The notes alone fill the budget exactly; the constraint left out at the ceiling takes
    # the older note with it, so the "… more" line it adds must fit too.
    older = _row("notes/old", json.dumps("Keep 32."), namespace="me")
    newer = _superseding("rules/new", older, "n" * 400, "me", tags=["constraint"])
    header = "Loom: 3 memories anchored to src/a.cpp — read before editing:"
    used = len(header) + len("- notes/old: Keep 32.") + 1
    filler = _row(
        "notes/f", json.dumps("f" * (240 - used - 1 - len("- notes/f: "))), namespace="me"
    )
    text, _, truncated = mff.render_block(
        "src/a.cpp", [newer, older, filler], 60, home="me", now=_NOW
    )
    lines = text.splitlines()
    assert truncated is True and lines[0] == header
    budgeted = "\n".join(ln for ln in lines if "decision or constraint" not in ln)
    assert len(budgeted) <= 60 * mff.CHARS_PER_TOKEN
    assert any(ln.startswith("- … ") and "lists them" in ln for ln in lines)


def test_a_more_line_from_a_constraint_left_out_by_its_sentence_fits_the_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A constraint whose line fits the ceiling and whose sentence on what was compared
    does not is left out, and takes the older note with it: the "… more" line that adds
    is inside the budget the notes alone would fill."""
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    older = _row("notes/old", json.dumps("Keep 32."), namespace="me")
    newer = _superseding(
        "rules/new", older, "n" * 100, "me", tags=["constraint"], code_state="moved"
    )
    line = len(mff._row_line(newer, _NOW, "me", mff._stage_of(newer))) + 1
    assert line <= 200 < line + len(_INDEXED) + 1
    header = "Loom: 3 memories anchored to src/a.cpp — read before editing:"
    used = len(header) + len("- notes/old: Keep 32.") + 1
    filler = _row(
        "notes/f", json.dumps("f" * (240 - used - 1 - len("- notes/f: "))), namespace="me"
    )
    text, _, truncated = mff.render_block(
        "src/a.cpp", [newer, older, filler], 60, home="me", now=_NOW
    )
    lines = text.splitlines()
    assert truncated is True and "rules/new [constraint]" not in text and _INDEXED not in text
    budgeted = "\n".join(ln for ln in lines if "decision or constraint" not in ln)
    assert len(budgeted) <= 60 * mff.CHARS_PER_TOKEN
    assert any(ln.startswith("- … ") and "lists them" in ln for ln in lines)


def test_notes_that_fit_exactly_print_beside_a_constraint_left_out_at_the_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    # The constraint supersedes nothing, so no "… more" line can appear and none is reserved.
    rule = _row("rules/long", json.dumps("n" * 400), tags=["constraint"], namespace="me")
    header = "Loom: 2 memories anchored to src/a.cpp — read before editing:"
    size = 240 - len(header) - 1 - len("- notes/f: ")
    note = _row("notes/f", json.dumps("f" * size), namespace="me")
    text, _, truncated = mff.render_block("src/a.cpp", [rule, note], 60, home="me", now=_NOW)
    lines = text.splitlines()
    assert truncated is True and lines[1] == "- notes/f: " + "f" * size
    assert len("\n".join(lines[:2])) == 60 * mff.CHARS_PER_TOKEN
    assert lines[2].endswith("loom_search: rules/long.")


def test_a_left_out_constraint_takes_the_older_row_it_supersedes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    older = _row("notes/old", json.dumps("Keep 32."), namespace="me")
    newer = _superseding("rules/new", older, "n" * 400, "me", tags=["constraint"])
    text, _, truncated = mff.render_block("src/a.cpp", [newer, older], 300, home="me", now=_NOW)
    lines = text.splitlines()
    assert truncated is True and "Keep 32." not in text
    # the older row is counted, never named as one to read
    assert lines[-2] == '- … 1 more; memory.for_file(path="src/a.cpp") lists them.'
    assert lines[-1].endswith("loom_search: rules/new.")


def test_a_left_out_budgeted_row_takes_the_older_constraint_it_supersedes() -> None:
    older = _row("rules/old", json.dumps("Keep 32."), namespace="me", tags=["constraint"])
    newer = _superseding("notes/new", older, "n" * 400, "me")
    text, _, truncated = mff.render_block("src/a.cpp", [newer, older], 60, home="me", now=_NOW)
    lines = text.splitlines()
    assert truncated is True and "Keep 32." not in text and "rules/old" not in text
    assert lines[-1] == '- … 2 more; memory.for_file(path="src/a.cpp") lists them.'


def test_the_left_out_line_names_five_keys_then_counts_the_rest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    hits = [_decision(f"design/{i}", "w" * 300, namespace="me") for i in range(8)]
    text, _, _ = mff.render_block("src/a.cpp", hits, 300, home="me", now=_NOW)
    assert text.splitlines()[-1].endswith(
        "loom_search: design/0, design/1, design/2, design/3, design/4 and 3 more."
    )


def test_a_long_key_is_cut_on_the_left_out_line(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 50)
    key = "design/" + "k" * 300
    hits = [_decision(key, "w" * 300, namespace="me")]
    text, _, _ = mff.render_block("src/a.cpp", hits, 300, home="me", now=_NOW)
    named = text.splitlines()[-1].split("loom_search: ", 1)[1]
    assert named == key[: mff._NAMED_KEY_CHARS - 1] + "…."


def test_a_decision_past_the_ceiling_leaves_room_for_a_later_one_that_fits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mff.settings, "memory_for_file_whole_tokens", 100)
    long = _decision("design/long", "w" * 600, namespace="me")
    short = _decision("design/short", namespace="me")
    text, _, _ = mff.render_block("src/a.cpp", [long, short], 300, home="me", now=_NOW)
    assert "- design/short [decision] (pinned): Decided X because Y." in text
    assert text.splitlines()[-1].endswith("loom_search: design/long.")


def test_a_decision_cut_at_the_read_is_left_out_and_named() -> None:
    # Longer than the ceiling: it cannot print whole, and the rows after it still print.
    cut = _decision("design/huge", value_truncated=True) | {"value": json.dumps("h" * 80)[:40]}
    text, _, truncated = mff.render_block(
        "src/a.cpp", [cut, _decision("design/b")], 300, home="me", now=_NOW
    )
    assert truncated is True and "[id: design/b]" in text and "hhh" not in text
    assert text.splitlines()[-2].endswith('design/huge (namespace "code-repo").')


def test_a_long_decision_and_a_constraint_print_under_the_default_budget() -> None:
    source = "knowledge:design-docs/" + "s" * 300
    hits = [
        _row("rules/r", "Keep 64 buckets.", tags=["constraint"], namespace="code-repo"),
        _decision("design/long", "v" * 900, source_resource_id=source),
    ]
    budget = MemoryForFileInput(org="o", namespace="me", path="a").token_budget
    text, _, truncated = mff.render_block("src/a.cpp", hits, budget, home="me", now=_NOW)
    lines = text.splitlines()
    assert truncated is False and budget == 300
    assert lines[1].startswith("- Team rule (") and lines[1].endswith("[id: rules/r]")
    assert lines[2].endswith(f"— source: {source} [id: design/long]")


def test_a_long_source_keeps_its_section() -> None:
    # A cut source would cite another document, or the document without its section.
    source = "knowledge:design-docs/" + "d" * 200 + ".pdf#Slide 7 > Spilling to disk"
    line = _lines([_decision("design/long", source_resource_id=source)])[1]
    assert line.endswith(f" — source: {source} [id: design/long]")


def test_a_source_with_a_line_break_stays_on_its_line() -> None:
    source = "knowledge:design-docs/a  b.pdf#Plan > Step\none\tlater"
    line = _lines([_decision("design/nl", source_resource_id=source)])[1]
    assert line.endswith(
        " — source: knowledge:design-docs/a  b.pdf#Plan > Step one\tlater [id: design/nl]"
    )


def test_a_row_too_long_for_the_budget_does_not_hide_the_rows_after_it() -> None:
    long = _row("notes/long", json.dumps("x" * 200), namespace="me")
    short = _row("rules/short", json.dumps("Keep 64."), namespace="me")
    text, tokens, truncated = mff.render_block("src/a.cpp", [long, short], 60, home="me", now=_NOW)
    lines = text.splitlines()
    assert truncated is True and tokens <= 60
    assert "- rules/short: Keep 64." in lines and "notes/long" not in text
    assert lines[-1].startswith("- … 1 more;")


def test_a_block_that_fits_whole_reserves_nothing() -> None:
    # 100 and 30 characters: the block fits in 193 of 200, so nothing is reserved or cut.
    hits = [_row("k0", json.dumps("a" * 94)), _row("k1", json.dumps("b" * 24))]
    text, tokens, truncated = mff.render_block("src/a.cpp", hits, 50, home="me")
    assert truncated is False and tokens <= 50
    assert text.splitlines()[1:] == ["- k0: " + "a" * 94, "- k1: " + "b" * 24]


def _superseding(
    key: str, older: dict[str, Any], value: str, ns: str, **over: Any
) -> dict[str, Any]:
    """A row placed above `older` by `_supersede_order`, carrying what it supersedes."""
    row = _row(key, json.dumps(value), namespace=ns, **over)
    return row | {
        "supersedes_key": older["memory_key"],
        "supersedes_ids": [older["memory_id"]],
        "supersedes": "bob",
        "supersedes_kind": "rule",
    }


def test_a_superseded_row_is_left_out_with_the_row_that_supersedes_it() -> None:
    older = _row("rules/old", json.dumps("Keep 32."), namespace="code-repo")
    newer = _superseding("rules/new", older, "n" * 200, "code-repo")
    text, tokens, truncated = mff.render_block(
        "src/a.cpp", [newer, older], 120, home="me", now=_NOW
    )
    assert truncated is True and tokens <= 120
    assert "rules/new" not in text and "rules/old" not in text
    assert '- … 2 more; memory.for_file(path="src/a.cpp") lists them.' in text.splitlines()


def test_another_writers_row_under_the_superseded_key_still_prints() -> None:
    # Keys are unique per writer, and the caller's own namespace can return two writers'
    # rows under one key: only the row the newer one supersedes is left out with it.
    bobs = _row("rules/build", json.dumps("Use make."), namespace="me", agent="bob")
    carols = _row("rules/build", json.dumps("Use ninja."), namespace="me", agent="carol")
    carols["memory_id"] = "id-carol-build"
    newer = _superseding("rules/x", bobs, "n" * 300, "me")
    text, _, truncated = mff.render_block("src/a.cpp", [newer, bobs, carols], 60, home="me")
    assert truncated is True and "Use make." not in text and "Use ninja." in text
    assert text.splitlines()[-1] == '- … 2 more; memory.for_file(path="src/a.cpp") lists them.'


def test_an_own_superseded_row_is_left_out_with_the_row_that_supersedes_it() -> None:
    older = _row("old", json.dumps("Keep 32."), namespace="me")
    newer = _superseding("new", older, "n" * 300, "me")
    text, _, truncated = mff.render_block("src/a.cpp", [newer, older], 60, home="me")
    assert truncated is True and "- new" not in text and "- old" not in text
    assert text.splitlines()[-1].startswith("- … 2 more;")


def _chain() -> list[dict[str, Any]]:
    """a <- b <- c linked by the conflict check, newest last, in the query's order:
    `a` (pinned) first, so the chain has to be reordered newest first."""
    a = _row("a", json.dumps("Keep 32."), namespace="me", pinned=1)
    b = _row("b", json.dumps("Keep 48."), namespace="me")
    c = _row("c", json.dumps("c" * 300), namespace="me")
    for day, row in enumerate([a, b, c], start=20):
        row["updated_at"] = datetime(2026, 9, day, 12, 0)
    a["conflict_with"], b["conflict_with"] = [b["memory_id"]], [a["memory_id"], c["memory_id"]]
    c["conflict_with"] = [b["memory_id"]]
    return mff._supersede_order([a, b, c])


def test_a_chain_of_superseding_rows_is_placed_newest_first() -> None:
    text, _, truncated = mff.render_block("src/a.cpp", _chain(), 10_000, home="me")
    keys = [ln.split(" ")[1].rstrip(":") for ln in text.splitlines()[1:]]
    assert truncated is False and keys == ["c", "b", "a"]


def test_a_chain_of_superseded_rows_is_left_out_with_its_head() -> None:
    text, _, truncated = mff.render_block("src/a.cpp", _chain(), 60, home="me")
    assert truncated is True and text.splitlines()[1:] == [
        '- … 3 more; memory.for_file(path="src/a.cpp") lists them.'
    ]


def test_a_row_superseding_two_rows_leaves_both_out_with_it() -> None:
    a = _row("a", json.dumps("Keep 32."), namespace="me", updated_at=datetime(2026, 9, 20))
    d = _row("d", json.dumps("Keep 16."), namespace="me", updated_at=datetime(2026, 9, 21))
    b = _row("b", json.dumps("b" * 300), namespace="me", updated_at=datetime(2026, 9, 22))
    b["conflict_with"] = [a["memory_id"], d["memory_id"]]
    a["conflict_with"], d["conflict_with"] = [b["memory_id"]], [b["memory_id"]]
    rows = mff._supersede_order([a, d, b])
    assert [r["memory_key"] for r in rows] == ["b", "a", "d"] and b["supersedes_key"] == "a"
    text, _, truncated = mff.render_block("src/a.cpp", rows, 60, home="me")
    assert truncated is True and text.splitlines()[1:] == [
        '- … 3 more; memory.for_file(path="src/a.cpp") lists them.'
    ]


def test_two_linked_definitions_are_two_terms() -> None:
    x = _row("definition/arr", json.dumps("ARR"), memory_type="definition", memory_id="id-1")
    y = _row("definition/mrr", json.dumps("MRR"), memory_type="definition", memory_id="id-2")
    x["conflict_with"], y["conflict_with"] = ["id-2"], ["id-1"]
    rows = mff._supersede_order([x, y])
    assert [r["memory_key"] for r in rows] == ["definition/arr", "definition/mrr"]
    assert not any(r.get("supersedes_key") for r in rows)


def test_two_linked_rows_with_one_timestamp_link_one_way() -> None:
    def pair() -> list[dict[str, Any]]:
        x = _row("x", json.dumps("Keep 32."), namespace="me", memory_id="id-1")
        y = _row("y", json.dumps("Keep 64."), namespace="me", memory_id="id-2")
        x["conflict_with"], y["conflict_with"] = ["id-2"], ["id-1"]
        return [x, y]

    rows = mff._supersede_order(pair())
    # The larger id is the newer row: y supersedes x, and x supersedes nothing.
    assert [r["memory_key"] for r in rows] == ["y", "x"]
    assert rows[0]["supersedes_key"] == "x" and not rows[1].get("supersedes_key")
    assert [r["memory_key"] for r in mff._supersede_order(pair()[::-1])] == ["y", "x"]


def test_mixed_rows_stay_inside_the_budget() -> None:
    hits = [_row(f"k{i}", json.dumps("r" * (20 + 37 * i % 200))) for i in range(12)]
    for budget in range(50, 600):
        text, tokens, truncated = mff.render_block("src/a.cpp", hits, budget, home="me")
        assert len(text) <= budget * mff.CHARS_PER_TOKEN and tokens <= budget
        assert truncated is text.splitlines()[-1].startswith("- … ")


def test_the_more_line_fits_inside_the_budget() -> None:
    hits = [_row(f"k{i}", json.dumps("r" * 100)) for i in range(12)]
    for budget in range(50, 400):
        text, tokens, truncated = mff.render_block("src/a.cpp", hits, budget, home="me")
        assert len(text) <= budget * mff.CHARS_PER_TOKEN and tokens <= budget
        assert truncated is text.splitlines()[-1].startswith("- … ")


def test_a_block_filling_the_budget_prints_whole_and_one_more_character_cuts_it() -> None:
    header = "Loom: 2 memories anchored to src/a.cpp — read before editing:"
    row0 = "- k0: " + "a" * 100
    budget = 80
    # The three lines and the two newlines between them fill the 320 characters of 80
    # tokens exactly.
    row1_chars = budget * mff.CHARS_PER_TOKEN - len(header) - len(row0) - 2
    row1 = "- k1: " + "b" * (row1_chars - len("- k1: "))

    def block(second: str) -> tuple[str, int, bool]:
        hits = [_row("k0", json.dumps("a" * 100)), _row("k1", json.dumps(second))]
        return mff.render_block("src/a.cpp", hits, budget, home="me")

    text, tokens, truncated = block(row1[6:])
    assert text == "\n".join([header, row0, row1]) and truncated is False and tokens == budget
    # One character more and row1 is left out, with room kept for the "… more" line.
    text, tokens, truncated = block(row1[6:] + "b")
    assert truncated is True and text.splitlines()[1:] == [
        row0,
        '- … 1 more; memory.for_file(path="src/a.cpp") lists them.',
    ]
    assert tokens <= budget


@pytest.mark.asyncio
async def test_the_source_is_read_into_the_hit_and_the_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH([_decision("design/spill", namespace=None)])
    monkeypatch.setattr(mff, "get_client", lambda: ch)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert out.rendered.splitlines()[1] == (
        f"- design/spill [decision] (pinned): Decided X because Y. — source: {_SOURCE}"
    )
    assert out.hits[0].source_resource_id == _SOURCE


def test_a_row_tagged_decision_is_a_decision() -> None:
    tagged = _decision("design/t", "v", memory_type="semantic", pinned=False)
    assert _lines([tagged])[1] == (
        f"- Decision (by alice, 3 days ago): v — source: {_SOURCE} [id: design/t]"
    )


def _conflicting(newer: dict[str, Any], older: dict[str, Any]) -> list[dict[str, Any]]:
    """The pair as the conflict check leaves it, ordered by `_supersede_order`."""
    older["updated_at"] = datetime(2026, 9, 20, 12, 0)
    newer["conflict_with"] = [older["memory_id"]]
    return mff._supersede_order([older, newer])


def test_a_row_superseding_a_tagged_decision_says_decision() -> None:
    old = _decision("design/old", memory_type="semantic", actor="human:bob")
    rows = _conflicting(_decision("design/new", "New.", memory_type="semantic"), old)
    assert rows[0]["supersedes_kind"] == "decision"
    assert _lines(rows)[1].startswith(
        "- Decision (by alice, 3 days ago; supersedes decision by bob) (pinned): New."
    )


def test_two_cross_linked_typed_decisions_are_two_decisions() -> None:
    # The conflict check links close decisions under different keys; neither supersedes.
    old = _decision("design/old", actor="human:bob")
    rows = _conflicting(_decision("design/new", "New."), old)
    assert [r["memory_key"] for r in rows] == ["design/old", "design/new"]
    assert not any(r.get("supersedes_key") for r in rows)


_FOOTER = (
    '- A team {what} wrong or outdated? memory.delete(namespace="code-repo", memory_key=<id>) '
    "removes it if you wrote it or are a maintainer; otherwise {steps}."
)
_RULE_STEP = "write a corrected rule for the file and tell its author"
_DECISION_STEP = "ask a maintainer to record the corrected decision with decision.record"


def test_a_block_of_typed_decisions_says_only_how_to_correct_a_decision() -> None:
    footer = _lines([_decision("design/a"), _decision("design/b")])[-1]
    assert footer == _FOOTER.format(what="decision", steps=_DECISION_STEP)


def test_a_block_of_rules_and_tagged_decisions_says_only_the_rule_step() -> None:
    rule = _decision("rules/r", "Keep 64.", memory_type="semantic", tags=["constraint"])
    tagged = _decision("design/t", memory_type="semantic")
    footer = _lines([rule, tagged])[-1]
    assert footer == _FOOTER.format(what="rule or decision", steps=_RULE_STEP)


def test_a_block_of_rules_and_decisions_says_both() -> None:
    rule = _decision("rules/r", "Keep 64.", memory_type="semantic", tags=["constraint"])
    footer = _lines([rule, _decision("design/a")])[-1]
    steps = f"{_RULE_STEP}; or {_DECISION_STEP}"
    assert footer == _FOOTER.format(what="rule or decision", steps=steps)


def test_a_typed_decision_without_the_tag_is_marked_in_its_own_namespace() -> None:
    own = _decision("design/own", "v", tags=[], namespace="me", source_resource_id="")
    assert _lines([own])[1] == "- design/own [decision] (pinned): v"


def test_an_attestation_adds_no_note_whether_current_or_stale() -> None:
    verified = _decision("design/v", pinned=False, verification="human")
    stale = _decision("design/s", pinned=False, verification="stale")
    first, second = _lines([verified, stale])[1:3]
    assert first.startswith("- Decision (by alice, 3 days ago): Decided X because Y.")
    assert second.startswith("- Decision (by alice, 3 days ago): Decided X because Y.")


def test_an_unpinned_decision_whose_code_changed_notes_only_the_code() -> None:
    said, line = _lines([_decision("design/c", pinned=False, code_state="changed")])[1:3]
    assert said == _INDEXED
    assert line.startswith(
        "- Decision (by alice, 3 days ago) (code_state=changed first_written=2026-03-02) (its code"
        " changed since it was written: check before relying on it): Decided X because Y."
    )


def test_a_note_names_the_commit_its_code_changed_at() -> None:
    hit = _decision("design/c", pinned=False, code_state="changed", code_changed_since="ab" * 20)
    assert _lines([hit])[2].startswith(
        "- Decision (by alice, 3 days ago) (code_state=changed first_written=2026-03-02) (its code"
        " changed since it was written, commit abababababab: check before relying on it):"
        " Decided X because Y."
    )


_MOVED = {
    "code_namespace": "code-a",
    "path": "src/a.cpp",
    "symbol": "DB::Reader::loadRows",
    "start_line": 12,
    "end_line": 40,
    "state": "moved",
    "was_path": "src/a.cpp",
    "was_symbol": "DB::Reader::fetchRows",
}
_MOVED_NOW = "`DB::Reader::fetchRows` is now `DB::Reader::loadRows` at src/a.cpp:12-40"
# what a block says once when a row it prints shows a link's state
_INDEXED = code_change.compared(["changed"])


def test_a_line_whose_code_moved_names_where_it_is_now() -> None:
    moved = _row("rules/moved", json.dumps("Keep 32."), code_state="moved", code_moved=[_MOVED])
    edited = _row(
        "rules/edited",
        json.dumps("Keep 48."),
        code_state="changed",
        code_changed_since="ab" * 20,
        code_moved=[_MOVED | {"state": "changed"}],
    )
    plain = _row("rules/plain", json.dumps("Keep 64."), code_state="moved", code_moved=[])
    assert _lines([moved, edited, plain])[1:] == [
        _INDEXED,
        f"- rules/moved (code_state=moved first_written=2026-03-02) (code moved: {_MOVED_NOW}): Keep 32.",
        "- rules/edited (code_state=changed first_written=2026-03-02) (its code changed since it was"
        f" written, commit abababababab: check before relying on it; {_MOVED_NOW}): Keep 48.",
        "- rules/plain (code_state=moved first_written=2026-03-02): Keep 64.",
    ]


def test_a_row_that_names_code_says_its_state_revision_and_write_day() -> None:
    """A row whose code changed names the commit its link was anchored at and the day it
    was written; an unlinked one says so; both print the text they were written with,
    under one sentence on what was compared. A row whose link is fresh, and a rule that
    names the file only in `files`, print their key and text alone."""
    cited = "Do not edit src/gen/table.py:1-50, set at lines 940-944."
    link = {"code_rev": "ba5e" * 10}
    fresh = _row("rules/fresh", json.dumps(cited), code_state="fresh", **link)
    edited = _row("rules/edited", json.dumps(cited), code_state="changed", **link)
    past = mff._as_printed(_row("notes/past", json.dumps(cited)))
    rule = mff._as_printed(_row("rules/plain", json.dumps("Keep 64.")))
    assert (past["code_state"], rule.get("code_state")) == ("unlinked", None)
    assert _lines([fresh, edited, past, rule])[1:] == [
        code_change.compared(["changed", "unlinked"]),
        f"- rules/fresh: {cited}",
        "- rules/edited (code_state=changed rev=ba5eba5eba5e first_written=2026-03-02) (its code"
        f" changed since it was written: check before relying on it): {cited}",
        f"- notes/past (code_state=unlinked first_written=2026-03-02): {cited}",
        "- rules/plain: Keep 64.",
    ]
    # each clause is about a row whose line shows that state
    assert _lines([edited, rule])[1] == _INDEXED
    assert _lines([past, rule])[1] == code_change.compared(["unlinked"])
    assert _lines([rule])[1:] == ["- rules/plain: Keep 64."]
    # a fresh link asks nothing of the reader: no state, commit, day or sentence
    assert _lines([fresh, rule])[1:] == [f"- rules/fresh: {cited}", "- rules/plain: Keep 64."]


def _elsewhere(key: str, **over: Any) -> dict[str, Any]:
    """A row the caller wrote in another namespace of their own, with a fresh link: its
    value is longer than the line, so its text is the line's 220 characters."""
    fields = {"namespace": "linked-records-notes", "own": True, "code_state": "fresh"}
    return _row(key, json.dumps("h" * 400), code_rev="ba5e" * 10, **(fields | over))


def test_a_block_of_fresh_rows_is_its_header_and_each_rows_key_and_text() -> None:
    """What a block costs beside its rows' text: the header, and each row's key with the
    namespace it is in. A fresh link adds no state, commit, day or sentence."""
    path = "linter/checkers/base/basic_checker.py"
    keys = ["wrapper_lambda_decision_steps_one", "wrapper_lambda_earlier_fixes_in_both_calls"]
    rows = [_elsewhere(k) for k in keys]
    header = f"Loom: 2 memories anchored to {path} — read before editing:"
    label = '- {} (namespace "linked-records-notes"): '
    text, _, truncated = mff.render_block(path, rows, 300, home="session", now=_NOW)
    assert text.splitlines() == [header, *(label.format(k) + "h" * 219 + "…" for k in keys)]
    assert not truncated
    # the header, each row's label and its 220 characters of text, a line each
    assert len(text) == 89 + (72 + 220) + (81 + 220) + 2
    assert len(text.encode()) == 690
    one, _, _ = mff.render_block(path, rows[:1], 300, home="session", now=_NOW)
    assert len(one.encode()) == 384
    # the same rows whose code changed carry their state in full, under its sentence
    changed = [r | {"code_state": "changed", "code_changed_since": "ab" * 20} for r in rows]
    said, first = mff.render_block(path, changed, 300, home="session", now=_NOW)[0].splitlines()[
        1:3
    ]
    assert said == _INDEXED
    assert first.startswith(
        '- wrapper_lambda_decision_steps_one (namespace "linked-records-notes") (code_state=changed'
        " rev=ba5eba5eba5e first_written=2026-03-02) (its code changed since it was written,"
        " commit abababababab: check before relying on it): hhh"
    )


def test_the_header_counts_no_row_the_block_leads_to_nowhere() -> None:
    """A row of the caller's other namespaces that is left out for room is on no "… more"
    line, whose call would not list it, so the header does not count it either."""
    rows = [_elsewhere(f"lesson/{i}") for i in range(5)]
    text, _, truncated = mff.render_block("src/a.cpp", rows, 300, home="session", now=_NOW)
    lines = text.splitlines()
    assert lines[0] == "Loom: 4 memories anchored to src/a.cpp — read before editing:"
    assert len(lines) == 5 and truncated and "more" not in text
    # a row of the request's own namespace that is left out is counted on its line
    mine = [_row(f"notes/n{i}", json.dumps("n" * 400)) for i in range(6)]
    text, _, _ = mff.render_block("src/a.cpp", mine, 300, home="session", now=_NOW)
    lines = text.splitlines()
    assert lines[0] == "Loom: 6 memories anchored to src/a.cpp — read before editing:"
    assert lines[-1] == '- … 2 more; memory.for_file(path="src/a.cpp") lists them.'
    # rows from elsewhere of which none fits leave no header over nothing
    assert mff.render_block("src/a.cpp", rows[:1], 50, home="session", now=_NOW) == ("", 0, True)


def test_the_sentence_is_inside_the_budget_and_goes_with_the_row_it_is_about() -> None:
    long = [_row(f"notes/n{i}", json.dumps("n" * 200)) for i in range(3)]
    past = _row("notes/past", json.dumps("Keep 32 in src/a.cpp."), code_state="unlinked")
    text, tokens, truncated = mff.render_block("src/a.cpp", [*long, past], 110, home="me", now=_NOW)
    assert truncated and tokens <= 110 and len(text) <= 110 * mff.CHARS_PER_TOKEN
    assert "notes/past" not in text and code_change.NOT_COMPARED not in text


def test_a_row_left_out_takes_its_sentence_with_it() -> None:
    """The row that prints with the sentence pays for it: a block that leaves its only
    unlinked row out has the whole budget for its other rows."""
    plain = [_row(f"notes/n{i}", json.dumps("n" * 100)) for i in range(2)]
    past = _row("notes/past", json.dumps("p" * 200 + " src/a.cpp"), code_state="unlinked")
    both, _, _ = mff.render_block("src/a.cpp", plain, 10_000, home="me", now=_NOW)
    # room for the two plain rows and the "… more" line, to the character
    more = mff._more_line("src/a.cpp", 1)
    budget = (len(both) + 1 + len(more)) // mff.CHARS_PER_TOKEN + 1
    hits = [plain[0], past, plain[1]]
    text, tokens, truncated = mff.render_block("src/a.cpp", hits, budget, home="me", now=_NOW)
    assert text.splitlines()[1:] == [*both.splitlines()[1:], more]
    assert truncated and tokens <= budget and code_change.NOT_COMPARED not in text


def test_a_moved_note_counts_against_the_token_budget() -> None:
    hits = [
        _row(f"rules/r{i}", json.dumps("Keep 32."), code_state="moved", code_moved=[_MOVED])
        for i in range(8)
    ]
    text, tokens, truncated = mff.render_block("src/a.cpp", hits, 100, home="me", now=_NOW)
    assert truncated and tokens <= 100 and "more; memory.for_file" in text


def _moved_row(**over: Any) -> dict[str, Any]:
    """A link row of memory `id-rules/moved` written against `fetchRows`, now `loadRows`."""
    from server.memory.store.code_links import LINK_COLS

    was = {"path": "src/a.cpp", "name": "DB::Reader::fetchRows"}
    row = {
        "org": "o",
        "namespace": "code-a",
        "memory_id": "id-rules/moved",
        "memory_key": "rules/moved",
        "agent": "claude-code",
        "code_namespace": "code-a",
        "path": "src/a.cpp",
        "qualified_name": "DB::Reader::loadRows",
        "start_line": 12,
        "end_line": 40,
        "state": "moved",
        "anchored_path": was["path"],
        "anchored_name": was["name"],
        "former": [was],
    }
    return LINK_COLS | row | over


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["current", "rewritten", "unreadable"])
async def test_the_block_and_the_hit_name_moved_code_only_from_current_readable_links(
    monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from server.memory.app import code_link_reads as app_reads
    from server.memory.store import code_links as store_links
    from tests.unit.ch_fake import RecordingCH

    row = _row("rules/moved", json.dumps("Keep 32."), matched_files=[])
    RecordingCH().on("FROM loom.memory FINAL", [row]).install(
        monkeypatch, "server.memory.app.for_file"
    )
    head = {
        "mid": "id-rules/moved",
        "namespace": "code-a",
        "user_id": "-",
        "tags": [],
        "files": [],
        # the memory was rewritten after the link was made from its earlier text
        "sha": "s2" if case == "rewritten" else "s1",
    }
    link = _moved_row(inputs_hash=app_reads.inputs_hash("s1", [], "code-a", "-"))

    async def for_paths(*a: Any, **k: Any) -> list[dict[str, Any]]:
        return [link]

    async def heads(org: str, memories: list[Any]) -> list[dict[str, Any]]:
        return [head]

    async def readable(org: str, nss: set[str]) -> set[str]:
        return set() if case == "unreadable" else set(nss)

    monkeypatch.setattr(store_links, "for_paths", for_paths)
    monkeypatch.setattr(store_links, "heads_by_identity", heads)
    monkeypatch.setattr(app_reads, "readable_namespaces", readable)
    monkeypatch.setattr("server.code.app.memory_links.trunk_namespace", lambda org, ns: "code-a")
    request = MemoryForFileInput(
        org="o", namespace="code-a", path="src/a.cpp", extra_namespaces=["code-a"]
    )
    out = await mff.handle_memory_for_file(request)
    (hit,) = out.hits
    if case == "current":
        assert [m.model_dump(exclude_defaults=True) for m in hit.code_moved] == [_MOVED]
        assert (
            f"- rules/moved (code_state=moved first_written=2026-03-02) (code moved: {_MOVED_NOW}):"
            " Keep 32."
        ) in out.rendered
        rows, _ = await mff.listing_rows(request)
        # the names a code answer matches against its symbols come from the same rows
        assert rows[0]["code_symbols"] == ["DB::Reader::loadRows"]
        assert rows[0]["code_moved"][0]["was_symbol"] == "DB::Reader::fetchRows"
    else:
        assert (hit.code_state, hit.code_moved) == ("", [])
        assert "code moved" not in out.rendered


def test_the_commit_is_the_first_link_in_the_worst_state_by_path_and_name() -> None:
    links = [
        {"state": "changed", "changed_since": "c2", "path": "b.py", "qualified_name": "f"},
        {"state": "changed", "changed_since": "c1", "path": "a.py", "qualified_name": "g"},
        {"state": "moved", "changed_since": "c3", "path": "0.py", "qualified_name": "h"},
    ]
    assert code_change.worst_commit(links) == "c1"
    # a state no read notes names no commit
    assert code_change.worst_commit([{"state": "moved", "changed_since": "c0"}]) == ""
    assert code_change.worst_commit([]) == ""


@pytest.mark.asyncio
async def test_the_attestation_is_read_into_the_hit_and_marks_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.hashing import sha256_value_json

    value = "Decided X because Y."
    good = sha256_value_json(json.dumps(value))
    rows = [
        _decision(
            "design/v",
            value,
            pinned=0,
            namespace=None,
            verified_by="human:carol",
            verified_sha256=good,
            content_sha256=good,
        ),
        _decision(
            "design/s",
            value,
            pinned=0,
            namespace=None,
            verified_by="human:carol",
            verified_sha256="f" * 64,
            content_sha256=good,
        ),
    ]
    monkeypatch.setattr(mff, "get_client", lambda: _CH(rows))
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert [h.verification for h in out.hits] == ["human", "stale"]
    first, second = out.rendered.splitlines()[1:3]
    assert first.startswith("- design/v [decision]: ")
    assert second.startswith("- design/s [decision]: ")


@pytest.mark.parametrize(
    ("value", "expected"),
    [('"short"', "human"), ('"' + "x" * 599 + '"', "stale")],
)
@pytest.mark.asyncio
async def test_without_a_stored_hash_only_an_uncut_value_reads_attested(
    monkeypatch: pytest.MonkeyPatch, value: str, expected: str
) -> None:
    from server.core.hashing import sha256_value_json

    # a note: a decision or constraint is read up to the ceiling, not cut at 600 bytes
    row = _decision(
        "notes/h",
        value,
        memory_type="semantic",
        tags=[],
        pinned=0,
        namespace=None,
        verified_by="human:carol",
        verified_sha256=sha256_value_json(value),
        content_sha256="",
    )
    # the select cuts the value at 600 bytes and flags it
    row["value_truncated"] = len(value) > mff._VALUE_BYTES
    row["value"] = value[: mff._VALUE_BYTES]
    monkeypatch.setattr(mff, "get_client", lambda: _CH([row]))
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert out.hits[0].verification == expected


def test_a_stored_value_is_printed_as_text() -> None:
    # memory.set stores the JSON text: no quotes, and non-ASCII as written.
    line = _lines([_decision("design/u", "Décidé — 決定した.")])[1]
    assert ": Décidé — 決定した. — source: " in line


def test_a_decision_whose_outcome_failed_says_so() -> None:
    failed = _decision("design/f", tags=["decision", "decision:outcome-known", "decision:failure"])
    assert _lines([failed])[1].startswith(
        "- Decision (by alice, 3 days ago) (pinned) (outcome: failed): "
    )


@pytest.mark.asyncio
async def test_a_value_cut_by_the_select_is_printed_as_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The select cuts a note's stored JSON at 600 bytes and flags it; the block decodes it.
    stored = json.dumps("Décidé " * 120)[:600]
    ch = _CH([_row("notes/long", stored, value_truncated=1)])
    monkeypatch.setattr(mff, "get_client", lambda: ch)
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    line = out.rendered.splitlines()[1]
    assert "- notes/long: Décidé Décidé" in line and "\\u" not in line and '"' not in line


@pytest.mark.parametrize("cut", [0, 1, 6, 11])
def test_a_cut_inside_a_surrogate_pair_leaves_no_half_of_it(cut: int) -> None:
    stored = json.dumps("a" * 10 + "😀" * 5)
    hit = _row("notes/e", stored[: len(stored) - 1 - cut], value_truncated=True, namespace="me")
    line = _lines([hit])[1]
    assert line.encode("utf-8")  # raises on a lone surrogate
    assert ": aaaaaaaaaa" in line


def test_a_lone_surrogate_in_a_whole_value_is_printed_encodable() -> None:
    hit = _decision("design/s", "a\ud800b")
    line = _lines([hit])[1]
    assert line.encode("utf-8") and ": a?b" in line


def test_a_cut_value_shorter_than_the_line_still_ends_in_an_ellipsis() -> None:
    # Escaped CJK fills 600 stored bytes with about 99 characters, well under the line's cap.
    cut = _row("notes/zh", json.dumps("决定" * 100)[:600], value_truncated=True, namespace="me")
    body = _lines([cut])[1].split("- notes/zh: ", 1)[1]
    assert body.startswith("决定") and body.endswith("…")


def test_a_rule_tagged_with_a_failure_is_not_a_failed_decision() -> None:
    rule = _row("rules/r", json.dumps("Keep it."), tags=["constraint", "decision:failure"])
    assert "(outcome: failed)" not in _lines([rule])[1]


def test_a_cut_object_value_prints_as_stored() -> None:
    raw = json.dumps({"k": "v" * 700})[:600]
    hit = _row("notes/o", raw, value_truncated=True, namespace="me")
    assert raw[:40] in _lines([hit])[1]


def test_a_decision_whose_source_changed_says_so_pinned_or_not() -> None:
    tags = ["decision", "source-changed"]
    evidence = {"use_guidance": {"freshness": {"source": "changed"}, "next_step": "recheck_source"}}
    pinned = _lines([_decision("design/p", tags=tags) | evidence])[1]
    assert pinned.startswith("- Decision (by alice, 3 days ago) (pinned) (source changed): ")
    own = _lines([_decision("design/u", tags=tags, pinned=False, namespace="me") | evidence])[1]
    assert own.startswith("- design/u [decision] (source changed): ")
    # A fact carrying the tag is no decision: nothing is added.
    fact = _row("fact", json.dumps("A plain fact."), tags=["source-changed"], namespace="me")
    assert "(source changed" not in _lines([fact | evidence])[1]


@pytest.mark.asyncio
@pytest.mark.parametrize("source_state", ["changed", "unknown"])
async def test_the_served_block_marks_only_a_checked_source_change(
    monkeypatch: pytest.MonkeyPatch, source_state: str
) -> None:
    rows = [
        _decision("extracted", "Decided spill.", pinned=False, tags=["decision", "source-changed"])
    ]

    async def states(org, selected):
        assert len(selected) == 1 and selected[0]["memory_key"] == "extracted"
        return [source_state]

    monkeypatch.setattr(mff, "guidance_source_states", states)
    monkeypatch.setattr(mff, "get_client", lambda: _CH(rows))
    out = await mff.handle_memory_for_file(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", token_budget=300)
    )
    assert ("(source changed)" in out.rendered) is (source_state == "changed")
    assert out.hits[0].use_guidance.freshness.source == source_state


def test_an_attested_decision_whose_source_changed_reads_source_changed() -> None:
    # `verification` as the handler derives it for an attestation binding the current value.
    hit = _decision(
        "design/a", pinned=False, tags=["decision", "source-changed"], verification="human"
    )
    hit["use_guidance"] = {"freshness": {"source": "changed"}, "next_step": "recheck_source"}
    line = _lines([hit])[1]
    assert line.startswith("- Decision (by alice, 3 days ago) (source changed): ")


@pytest.mark.asyncio
async def test_listing_rows_carry_what_each_row_supersedes(monkeypatch: pytest.MonkeyPatch) -> None:
    """The lessons on code answers read `supersedes_ids` from here to leave an older row
    out with its superseder."""
    older = _row("rules/old", json.dumps("Keep 32."), updated_at=datetime(2026, 9, 20))
    newer = _row("rules/new", json.dumps("Keep 48."), updated_at=datetime(2026, 9, 22))
    newer["conflict_with"], older["conflict_with"] = [older["memory_id"]], [newer["memory_id"]]
    monkeypatch.setattr(mff, "get_client", lambda: _CH([older, newer]))
    rows, _ = await mff.listing_rows(MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp"))
    assert [r["memory_key"] for r in rows] == ["rules/new", "rules/old"]
    assert rows[0]["supersedes_ids"] == [older["memory_id"]] and rows[1]["supersedes_ids"] == []


@pytest.mark.asyncio
async def test_the_listing_and_the_block_keep_the_commit_a_changed_link_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The review brief reads `code_changed_since` from the listing, and the rendered block
    names it: the shared row helper keeps it beside the ids."""
    row = _row(
        "rules/x", json.dumps("Keep 32."), code_state="changed", code_changed_since="ab" * 20
    )

    async def _merged(*_a: Any, **_k: Any) -> tuple[list[dict[str, Any]], bool, int]:
        return [dict(row)], False, 0

    monkeypatch.setattr(mff, "_merged_rows", _merged)
    request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    rows, _ = await mff.listing_rows(request)
    assert rows[0]["code_changed_since"] == "ab" * 20
    out = await mff.handle_memory_for_file(request)
    assert "commit abababababab" in out.rendered


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "display",
    [
        {"value": '{"quarantined": {}}'},
        {"excerpt": '{"description": "preview', "procedure_fields": '{"quarantined": {}}'},
        {
            "value": '{"description": "preview',
            "value_truncated": True,
            "procedure_fields": '{"quarantined": {}}',
        },
    ],
)
async def test_file_guidance_marks_quarantined_procedure_inspect_only(display):
    row = {
        "memory_type": "procedural",
        "status": "active",
        "tags": [],
        "files": [],
        **display,
    }
    await mff.guided_file_rows("o", [row])
    assert row["use_guidance"].next_step == "inspect_only"


# A fix record as a capture writes it: the cause in the present tense, "Fixed in", the tests.
_CAUSE = (
    "`Reader.load_rows` in src/store/reader.py returns the rows of a closed cursor when"
    " the batch ends on a page boundary, so the caller reads a stale page"
) + ", then the next page" * 8
_TESTS = " Tests passed after the change: `pytest tests/test_reader.py`."
_FIXED = " Fixed in `Reader.load_rows` in src/store/reader.py." + _TESTS
_BEFORE = "; before the fix: "
_UNSEEN = "fix recorded, not seen in the file as indexed" + _BEFORE
# The lead of a record whose links cannot tell whether the index shows its change.
_RECORDED = "fix recorded" + _BEFORE
_COMMIT_TAGS = ["fix-record", "code", "session-change", "change:0123456789ab" + "c" * 28]


def _link(name: str, start: int = 0, end: int = 0, state: str = "fresh") -> dict[str, Any]:
    """A link of a memory to a definition of src/store/reader.py, as a row's `links` hold it."""
    return {
        "path": "src/store/reader.py",
        "qualified_name": f"src.store.reader.{name}",
        "start_line": start,
        "end_line": end,
        "state": state,
    }


def _fix(
    *links: dict[str, Any], cause: str = _CAUSE + ".", fixed: str = _FIXED, **over: Any
) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "tags": ["fix-record", "code", "session-change"],
        "namespace": "me",
        "links": list(links),
        "code_state": code_change.worst([a["state"] for a in links]),
    }
    return _row("fix/load_rows_1a2b3c4d", json.dumps(cause + fixed), **(fields | over))


def _fix_body(*links: dict[str, Any], **over: Any) -> str:
    """What the block prints after the name and notes of a fix record with `links`; the
    notes of a row with a code state close with a bracket, and may hold a colon."""
    hit = _fix(*links, **over)
    return _lines([hit])[-1].split("): " if mff._shown_state(hit) else ": ", 1)[1]


def _fixed_in(*names: str) -> str:
    """The "Fixed in" clause of a record whose session changed `names`, and its tests."""
    return f" Fixed in {' and '.join(f'`{n}`' for n in names)} in src/store/reader.py." + _TESTS


def test_a_fix_record_opens_with_where_the_fix_was_and_that_it_is_past() -> None:
    assert len(_CAUSE) >= 300
    body = _fix_body(_link("Reader.load_rows", 12, 40))
    lead = "fixed earlier in Reader.load_rows (lines 12-40)" + _BEFORE
    assert body.startswith(lead + "`Reader.load_rows` in src/store/reader.py returns the rows")
    assert len(body) <= mff._LINE_CHARS and body.endswith("…")
    # the notes on the row's code state stay before it; a fresh link has none
    assert _lines([_fix(_link("Reader.load_rows", 12, 40))])[-1].startswith(
        "- fix/load_rows_1a2b3c4d: fixed earlier in "
    )
    assert _lines([_fix(_link("Reader.load_rows", 12, 40, "changed"))])[-1].startswith(
        "- fix/load_rows_1a2b3c4d (code_state=changed first_written=2026-03-02) (its code changed"
        " since it was written: check before relying on it): fixed earlier in "
    )


def test_a_fix_record_names_only_the_definitions_its_fixed_in_clause_names() -> None:
    """The cause names `_advance` too, and the link pass links every name of the text."""
    cause = _CAUSE.replace("when the batch", "because `_advance` closes it when the batch") + "."
    advance, close = _link("_advance", 5, 9), _link("Reader.close", 10, 11)
    fixed = _link("Reader.load_rows", 12, 40)
    # the fixed name waits for trunk to show the change: only the cause's is linked
    assert _fix_body(advance, cause=cause).startswith(_UNSEEN + "`Reader.load_rows` in")
    # and once it is linked, it is the one named, whatever the file holds above it
    lead = "fixed earlier in Reader.load_rows (lines 12-40)" + _BEFORE
    assert _fix_body(advance, close, fixed, cause=cause).startswith(lead + "`Reader.load_rows`")


def test_a_fix_record_names_two_of_its_definitions_in_the_files_order() -> None:
    rows, close, stop = _link("load_rows", 12, 40), _link("close", 44, 60), _link("stop", 70, 90)
    # the cause names the function as the clause does
    three = {
        "cause": _CAUSE.replace("Reader.load_rows", "load_rows") + ".",
        "fixed": _fixed_in("stop", "load_rows", "close"),
    }
    both = "fixed earlier in load_rows (lines 12-40) and close (lines 44-60)" + _BEFORE
    assert _fix_body(close, rows, **three).startswith(both + "`load_rows` in")
    assert _fix_body(stop, close, rows, **three).startswith(both + "`load_rows` in")
    # two names whose lines would take the lead to its length are named without them
    methods = [_link("Reader.load_rows", 2268, 2331), _link("Reader.close_cursor", 2340, 2390)]
    lead = "fixed earlier in Reader.load_rows and Reader.close_cursor" + _BEFORE
    two = _fixed_in("Reader.load_rows", "Reader.close_cursor")
    assert _fix_body(*methods, fixed=two).startswith(lead + "`Reader.load_rows`")
    # a link the index gives no lines for is named alone, after the ones it gives lines for
    assert _fix_body(_link("stop"), close, **three).startswith(
        "fixed earlier in close (lines 44-60) and stop" + _BEFORE
    )
    # a definition two trunks both hold is named once
    assert _fix_body(rows, rows, **three).startswith(
        "fixed earlier in load_rows (lines 12-40)" + _BEFORE
    )


def test_a_fix_record_lead_is_cut_under_its_length() -> None:
    names = ["Reader." + "load_rows_" * 6, "Reader." + "close_" * 9]
    body = _fix_body(_link(names[0], 12, 40), _link(names[1], 44, 60), fixed=_fixed_in(*names))
    lead = body[: body.index(_BEFORE) + len(_BEFORE)]
    assert lead.startswith("fixed earlier in Reader.load_rows_load_rows_") and "…" in lead
    assert len(lead) < mff._FIX_LEAD_CHARS and len(body) <= mff._LINE_CHARS
    assert body[len(lead) :].startswith("`Reader.load_rows` in src/store/reader.py")


@pytest.mark.parametrize(
    "links",
    [
        [],
        [_link("Reader.load_rows", 12, 40, "unresolved")],
        [_link("Reader.load_rows", 12, 40, "missing")],
        # a link to the file itself names no definition
        [{"path": "src/store/reader.py", "qualified_name": "", "state": "fresh"}],
    ],
)
def test_a_fix_record_the_links_do_not_show_is_a_recorded_fix_with_its_commit(
    links: list[dict[str, Any]],
) -> None:
    """Between a session's end and its merge the indexed repository still has the defect."""
    body = _fix_body(*links)
    assert body.startswith(_UNSEEN + "`Reader.load_rows` in src/store/reader.py")
    assert len(body) <= mff._LINE_CHARS and "fixed earlier" not in body
    lead = "fix recorded in commit 0123456789ab, not seen in the file as indexed" + _BEFORE
    assert len(lead) < mff._FIX_LEAD_CHARS
    assert _fix_body(*links, tags=_COMMIT_TAGS).startswith(lead + "`Reader.load_rows` in")


@pytest.mark.parametrize(
    ("cause", "fixed"),
    [
        # the cause names the method without its class
        (_CAUSE.replace("`Reader.load_rows`", "`load_rows`"), _FIXED),
        # as a word of its prose
        (_CAUSE + ", because load_rows keeps the cursor", _FIXED),
        # with the class the clause leaves out
        (_CAUSE, _fixed_in("load_rows")),
        # with the other separator
        (_CAUSE.replace("Reader.load_rows", "Reader::load_rows"), _FIXED),
    ],
)
def test_a_fix_record_that_names_a_fixed_definition_two_ways_claims_no_state(
    cause: str, fixed: str
) -> None:
    """The link pass holds back the clause's spelling only: the other one is linked at
    once, to the definition as the index has it before the change."""
    link = _link("Reader.load_rows", 12, 40)
    body = _fix_body(link, cause=cause + ".", fixed=fixed)
    assert body.startswith(_RECORDED + cause[:24]) and len(body) <= mff._LINE_CHARS
    lead = "fix recorded in commit 0123456789ab" + _BEFORE
    assert _fix_body(link, cause=cause + ".", fixed=fixed, tags=_COMMIT_TAGS).startswith(lead)
    # with no link either: the record's links are not what tells
    assert _fix_body(cause=cause + ".", fixed=fixed).startswith(_RECORDED)


def test_a_fix_record_cut_at_the_read_claims_a_state_only_with_its_whole_clause() -> None:
    link = _link("Reader.load_rows", 12, 40)
    # the cut falls in the cause: the names after "Fixed in" were not read, so the link
    # is compared with nothing
    long = _fix(link, cause=_CAUSE + ", then the next page" * 20 + ".")
    cut = long | {"value": long["value"][: mff._VALUE_BYTES], "value_truncated": True}
    assert "Fixed in" not in cut["value"]
    assert _lines([cut])[-1].split(": ", 1)[1].startswith(_RECORDED + "`Reader.load_rows` in")
    named = cut | {"tags": _COMMIT_TAGS}
    assert (
        _lines([named])[-1]
        .split(": ", 1)[1]
        .startswith("fix recorded in commit 0123456789ab" + _BEFORE + "`Reader.load_rows` in")
    )
    # the cut falls in the clause
    inside = long["value"][: mff._VALUE_BYTES - 40] + " Fixed in `Reader.load_rows` in src/sto"
    cut = long | {"value": inside, "value_truncated": True}
    assert _lines([cut])[-1].split(": ", 1)[1].startswith(_RECORDED + "`Reader.load_rows` in")
    # a row tagged by hand that states no fix reads the same once it is cut: the part
    # read does not tell it from a record whose clause is past the cut
    plain = _fix(link, cause=_CAUSE + ", then the next page" * 20 + ".", fixed="")
    cut = plain | {"value": plain["value"][: mff._VALUE_BYTES], "value_truncated": True}
    assert _lines([cut])[-1].split(": ", 1)[1].startswith(_RECORDED + "`Reader.load_rows` in")
    # the cut falls in the test commands: the clause was read whole
    tests = _fix(link, fixed=_FIXED[:-2] + " -k page" * 40 + "`.")
    cut = tests | {"value": tests["value"][: mff._VALUE_BYTES], "value_truncated": True}
    assert "Tests passed after the change: `pytest" in cut["value"]
    assert (
        _lines([cut])[-1]
        .split(": ", 1)[1]
        .startswith("fixed earlier in Reader.load_rows (lines 12-40)" + _BEFORE)
    )


def test_a_fix_record_reads_the_columns_of_a_link_row() -> None:
    fixed = " Fixed in `DB::Reader::loadRows` in src/a.cpp." + _TESTS
    assert _fix_body(_moved_row(), fixed=fixed).startswith(
        "fixed earlier in DB.Reader.loadRows (lines 12-40);"
    )


def test_a_fix_record_that_opens_with_fixed_in_prints_as_stored() -> None:
    """The record stated from the client's names has no cause: its text says the fix itself."""
    assert _fix_body(_link("Reader.load_rows", 12, 40), cause="") == _FIXED.strip()


def test_a_fix_record_whose_line_holds_its_fixed_in_clause_prints_as_stored() -> None:
    """Its own text says where the fix was: a lead would only push that out of the line."""
    link = _link("Reader.load_rows", 12, 40)
    short = "`Reader.load_rows` in src/store/reader.py returns a closed cursor's rows."
    assert len(short + _FIXED) < mff._LINE_CHARS
    assert _fix_body(link, cause=short) == short + _FIXED
    # cut in its test commands: the line is the one `main` prints
    text = short + _FIXED[:-2] + " -k page_boundary" * 4 + "`."
    assert len(text) > mff._LINE_CHARS
    line = text[: mff._LINE_CHARS - 1].rstrip() + "…"
    assert "Tests passed after the change: `pytest" in line
    assert _fix_body(link, cause=short, fixed=text[len(short) :]) == line
    # a row someone tagged by hand states no fix: nothing says it is one
    assert _fix_body(link, fixed="") == (_CAUSE + ".")[: mff._LINE_CHARS - 1].rstrip() + "…"


def test_rows_that_are_no_capped_fix_record_print_as_before() -> None:
    link = _link("Reader.load_rows", 12, 40)
    text = _CAUSE + "." + _FIXED
    cut = text[: mff._LINE_CHARS - 1].rstrip() + "…"
    note = _fix(link, tags=["code", "session-change"])
    decision = _decision("design/spill", namespace="me", links=[link])
    rule = _row("rules/r", json.dumps("Keep " + "q" * 500 + "."), tags=["constraint"])
    # a fix record that is a constraint prints whole, its "Fixed in" with it
    whole = _fix(link, tags=["fix-record", "constraint"])
    assert _lines([note, decision, rule, whole])[1:] == [
        f"- fix/load_rows_1a2b3c4d: {cut}",
        f"- design/spill [decision] (pinned): Decided X because Y. — source: {_SOURCE}",
        "- rules/r [constraint]: Keep " + "q" * 500 + ".",
        "- fix/load_rows_1a2b3c4d [constraint]: " + text,
    ]


def test_a_cut_fix_record_takes_no_more_of_the_block() -> None:
    """The lead is inside the line: the body of a record that was cut is as long as the
    body of the same text without the record's tag, to the space a cut trims."""
    link = _link("Reader.load_rows", 12, 40)
    other = _row("notes/n", json.dumps("Keep 64."))
    fixed, _, _ = mff.render_block("src/store/reader.py", [_fix(link), other], 300, home="me")
    plain, _, _ = mff.render_block(
        "src/store/reader.py", [_fix(link, tags=["code"]), other], 300, home="me"
    )
    assert "…" in plain and "Fixed in" not in plain
    for block in (fixed, plain):
        body = block.splitlines()[-2].split(": ", 1)[1]
        assert mff._LINE_CHARS - 1 <= len(body) <= mff._LINE_CHARS
    assert abs(len(fixed) - len(plain)) <= 1
    assert fixed.splitlines()[-1] == "- notes/n: Keep 64."


def test_a_listing_and_a_team_line_open_a_fix_record_the_same_way() -> None:
    lead = "fixed earlier in Reader.load_rows (lines 12-40)" + _BEFORE + "`Reader.load_rows` in"
    link = _link("Reader.load_rows", 12, 40)
    assert mff.listing_line(_fix(link)).split(": ", 1)[1].startswith(lead)
    # a listing cuts a constraint at the line, so its fix record opens like any other
    listed = mff.listing_line(_fix(link, tags=["fix-record", "constraint"]))
    assert listed.split(": ", 1)[1].startswith(lead) and listed.endswith("…")
    team = _lines([_fix(link, namespace="code-repo", actor="human:alice")])[-2]
    assert team.startswith("- Team rule (by alice, 14 days ago): ")
    assert team.split(": ", 1)[1].startswith(lead)
    assert team.endswith(" [id: fix/load_rows_1a2b3c4d]")


@pytest.mark.asyncio
async def test_the_served_block_names_the_definition_a_fix_record_is_linked_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The links of the read reach the line: the block the op renders names the place."""
    from server.memory.app import code_link_reads as app_reads
    from server.memory.store import code_links as store_links
    from tests.unit.ch_fake import RecordingCH

    fixed = " Fixed in `DB::Reader::loadRows` in src/a.cpp." + _TESTS
    row = _fix(fixed=fixed, matched_files=[], namespace="code-a")
    RecordingCH().on("FROM loom.memory FINAL", [row]).install(
        monkeypatch, "server.memory.app.for_file"
    )
    head = {
        "mid": row["memory_id"],
        "namespace": "code-a",
        "user_id": "-",
        "tags": row["tags"],
        "files": [],
        "sha": "s1",
    }
    link = _moved_row(
        memory_id=row["memory_id"],
        memory_key=row["memory_key"],
        state="fresh",
        anchored_name="DB::Reader::loadRows",
        former=[],
        inputs_hash=app_reads.inputs_hash("s1", [], "code-a", "-"),
    )

    async def for_paths(*a: Any, **k: Any) -> list[dict[str, Any]]:
        return [link]

    async def heads(org: str, memories: list[Any]) -> list[dict[str, Any]]:
        return [head]

    async def readable(org: str, nss: set[str]) -> set[str]:
        return set(nss)

    monkeypatch.setattr(store_links, "for_paths", for_paths)
    monkeypatch.setattr(store_links, "heads_by_identity", heads)
    monkeypatch.setattr(app_reads, "readable_namespaces", readable)
    monkeypatch.setattr("server.code.app.memory_links.trunk_namespace", lambda org, ns: "code-a")
    request = MemoryForFileInput(
        org="o", namespace="code-a", path="src/a.cpp", extra_namespaces=["code-a"]
    )
    out = await mff.handle_memory_for_file(request)
    assert ": fixed earlier in DB.Reader.loadRows (lines 12-40); before the fix: `Reader." in (
        out.rendered
    )
    rows, _ = await mff.listing_rows(request)
    assert "fixed earlier in DB.Reader.loadRows (lines 12-40);" in mff.listing_line(rows[0])


@pytest.mark.asyncio
@pytest.mark.parametrize("unchecked", [False, True])
async def test_a_listing_read_for_an_unchecked_revision_gives_no_positive_guidance(
    monkeypatch: pytest.MonkeyPatch, unchecked: bool
) -> None:
    """A code answer from a non-trunk branch lists rows whose link was checked against trunk:
    the guidance is held at an unknown code state, not `follow_if_applicable`."""
    from server.memory.app import path_lessons

    async def fresh(_org, rows):
        return ["fresh"] * len(rows)

    async def unchanged(_org, rows):
        return ["unchanged"] * len(rows)

    monkeypatch.setattr(mff, "guidance_code_states", fresh)
    monkeypatch.setattr(mff, "guidance_source_states", unchanged)
    monkeypatch.setattr(mff, "get_client", lambda: _CH([_row("rules/a", json.dumps("Keep 32."))]))
    found = await path_lessons.lessons_for_paths(
        "o", ["ns"], "", ["src/a.cpp"], token_budget=0, unchecked=unchecked
    )
    freshness = found.rows[0]["use_guidance"]["freshness"]
    assert freshness["code"] == ("unknown" if unchecked else "fresh")


async def test_a_failed_extra_namespace_read_is_dropped_and_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.observability import degradations

    async def extras(_input: Any) -> list[str]:
        return ["code-x"]

    async def linked(*_: Any) -> dict[str, Any]:
        return {}

    async def rows_for(
        _input: Any, ns: str, _path: str, _tags: Any, link: Any, **__: Any
    ) -> list[dict[str, Any]]:
        await link
        if ns == "code-x":
            raise TimeoutError
        return [_row("style", json.dumps("Two spaces."), namespace=ns)]

    monkeypatch.setattr(mff, "_readable_extras", extras)
    monkeypatch.setattr(mff, "_linked", linked)
    monkeypatch.setattr(mff, "_rows_for", rows_for)
    request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    with degradations.unit():
        rows, skipped, _dropped = await mff._merged_rows(request, "src/a.cpp", line=ServeLine())
        assert degradations.current() == [
            "memory.for_file: other_namespaces_dropped (TimeoutError)"
        ]
    assert [r["memory_key"] for r in rows] == ["style"] and not skipped


# --- undecided rows -------------------------------------------------------------

_ASSISTANT = ["source:claude-code", "source_role:assistant"]
_IDEA = "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later"
_HEAD = "Loom: 1 memory anchored to src/a.cpp — read before editing:"


def _idea(key: str = "ci_cache_redis_sidecar", **over: Any) -> dict[str, Any]:
    """The Redis-sidecar idea a coding session floated, as `loom.memory` holds it."""
    tags = [*_ASSISTANT, "decision", "decision:proposed"]
    fields = {"memory_type": "decision", "tags": tags, "source_resource_id": ""}
    return _row(key, json.dumps(_IDEA), **(fields | over))


def test_an_own_undecided_row_is_labelled_under_the_legend() -> None:
    text, _, _ = mff.render_block("src/a.cpp", [_idea()], 10_000, home="me", now=_NOW)
    assert text.splitlines() == [
        _HEAD,
        served_label.legend(["(undecided, said=assistant)"]),
        # the label says what it is, so no `[decision]` marker
        f"- ci_cache_redis_sidecar: (undecided, said=assistant) {_IDEA}",
    ]


def test_a_team_undecided_row_names_whose_session_saved_it() -> None:
    team = _idea(namespace="code-repo", actor="human:dana", updated_at=datetime(2026, 9, 22, 12))
    lines = _lines([team])
    assert lines[1] == served_label.legend(["(undecided, said=assistant)"], writer_shown=True)
    assert lines[2] == (
        f"- Team memory (by dana, 3 days ago): (undecided, said=assistant) {_IDEA}"
        " [id: ci_cache_redis_sidecar]"
    )


def test_team_head_for_labelled_rows() -> None:
    team = {"namespace": "code-repo", "actor": "human:dana"}
    rows = [
        _idea("a", **team, memory_type="preference", tags=_ASSISTANT),
        _idea("b", **team),
        _idea("c", **team, pinned=True),
        _idea(
            "d", **team, memory_type="preference", tags=["source:claude-code", "source_role:user"]
        ),
    ]
    heads = {line.split(" (")[0] for line in _lines(rows) if line.startswith("- ")}
    by_key = {
        line.rsplit("[id: ", 1)[1].rstrip("]"): line.split(" (")[0]
        for line in _lines(rows)
        if "[id: " in line
    }
    assert heads >= {"- Team memory", "- Decision", "- Team rule"}
    assert by_key == {
        "a": "- Team memory",
        "b": "- Team memory",
        "c": "- Decision",
        "d": "- Team rule",
    }


def test_a_pinned_idea_prints_the_option_alone() -> None:
    lines = _lines([_idea(pinned=True)])
    assert (
        lines[1]
        == "- ci_cache_redis_sidecar [decision] (pinned): Move CI caching to a Redis sidecar"
    )


def test_a_decided_value_opening_with_a_quote_loses_only_its_hedge() -> None:
    """Fails when the block reads a decided row's text as JSON a second time: a value that
    opens with a quoted phrase would then keep its hedge."""
    value = '"pnpm" for every package — floated by the assistant'
    pinned = _row(
        "ci_cache_redis_sidecar",
        json.dumps(value),
        memory_type="preference",
        tags=_ASSISTANT,
        pinned=True,
    )
    assert _lines([pinned])[1] == '- ci_cache_redis_sidecar (pinned): "pnpm" for every package'


def test_attested_row_reads_verification() -> None:
    # The block prints served hits, which hold `verification` and no attestation columns.
    row = _idea(memory_type="preference", tags=_ASSISTANT, verification="human")
    lines = _lines([row])
    assert len(lines) == 2 and "undecided" not in lines[1]


def test_labelled_rows_stay_inside_the_budget() -> None:
    own = [_row(f"k{i}", json.dumps("r" * (20 + 37 * i % 200)), memory_type="preference",
                tags=_ASSISTANT) for i in range(6)]  # fmt: skip
    team = [
        _row(
            f"t{i}",
            json.dumps("t" * 60),
            memory_type="preference",
            tags=_ASSISTANT,
            namespace="team",
            actor="human:dana",
        )  # fmt: skip
        for i in range(3)
    ]
    plain = [_row(f"p{i}", json.dumps("p" * 40)) for i in range(3)]
    # A block of team rows needs room for its removal footer first, labelled or not.
    for hits, least in (([*plain, *own], 50), ([*plain, *team, *own], 100)):
        for budget in range(least, 700):
            text, tokens, truncated = mff.render_block("src/a.cpp", hits, budget, home="me")
            assert len(text) <= budget * mff.CHARS_PER_TOKEN and tokens <= budget, budget
            assert truncated is any(line.startswith("- … ") for line in text.splitlines())


@pytest.mark.asyncio
async def test_listing_rows_leave_out_undecided(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [_idea("idea"), _row("rule", json.dumps("Keep 32."), tags=["source_role:user"])]

    async def _merged(*_a: Any, **_k: Any) -> tuple[list[dict[str, Any]], bool, int]:
        return [dict(r) for r in rows], False, 0

    async def _states(_org: str, found: list[dict[str, Any]]) -> list[str]:
        return ["unknown"] * len(found)

    monkeypatch.setattr(mff, "_merged_rows", _merged)
    monkeypatch.setattr(mff, "guidance_code_states", _states)
    monkeypatch.setattr(mff, "guidance_source_states", _states)
    listed, _ = await mff.listing_rows(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert [r["memory_key"] for r in listed] == ["rule"]


@pytest.mark.asyncio
async def test_a_labelled_row_guidance_says_undecided(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _states(_org: str, found: list[dict[str, Any]]) -> list[str]:
        return ["unknown"] * len(found)

    monkeypatch.setattr(mff, "guidance_code_states", _states)
    monkeypatch.setattr(mff, "guidance_source_states", _states)
    rows = [_idea("idea"), _row("rule", json.dumps("Keep 32."))]
    await mff.guided_file_rows("o", rows)
    assert "stage_undecided" in rows[0]["use_guidance"].reasons
    assert "stage_undecided" not in rows[1]["use_guidance"].reasons


# --- out-of-date rows ---------------------------------------------------------------------

_MERGED = {"ref": "#12", "kind": "pr", "state": "merged", "at": "2026-12-09T10:00:00Z"}
_OUT_OF_DATE = "(out of date: PR #12 merged 2026-12-09)"


def _flag(writer: str = "") -> Any:
    from server.memory.domain.event_refs import EventFlag

    return EventFlag.model_validate({**_MERGED, "cue": "in_progress", "writer": writer})


def _sign_in(monkeypatch: pytest.MonkeyPatch, *, on: bool = True) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "auth_required", on)
    monkeypatch.setattr(settings, "identity_provider", "gateway" if on else "single-user")


def _flags_by_key(monkeypatch: pytest.MonkeyPatch, flags: dict[str, Any]) -> None:
    """The event read flags the rows under these keys, as `guidance_event_flags` hands
    them back; every other row is not out of date. The code and source reads know
    nothing."""

    async def event_flags(_org: str, rows: list[dict[str, Any]]) -> list[Any]:
        return [flags.get(r["memory_key"]) for r in rows]

    async def unknown(_org: str, rows: list[dict[str, Any]]) -> list[str]:
        return ["unknown"] * len(rows)

    monkeypatch.setattr(mff, "guidance_event_flags", event_flags)
    monkeypatch.setattr(mff, "guidance_code_states", unknown)
    monkeypatch.setattr(mff, "guidance_source_states", unknown)


async def _for_file(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]], **kw: Any) -> Any:
    monkeypatch.setattr(mff, "get_client", lambda: _CH(rows))
    request = MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp", **kw)
    return await mff.handle_memory_for_file(request)


@pytest.mark.asyncio
async def test_marked_hit_carries_event_and_label(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [
        _row("auth", json.dumps("Auth refactor waits on PR #12.")),
        _row("plain", json.dumps("Deploys are Tue/Thu.")),
    ]
    _flags_by_key(monkeypatch, {"auth": _flag()})
    out = await _for_file(monkeypatch, rows)
    marked, plain = out.hits
    assert marked.event == _flag()
    assert marked.use_guidance is not None and marked.use_guidance.next_step == "recheck_source"
    lines = out.rendered.splitlines()
    assert lines[1] == f"{served_label.OUT_OF_DATE_PART}."
    assert f"- auth: {_OUT_OF_DATE} Auth refactor waits on PR #12." in lines
    assert "- plain: Deploys are Tue/Thu." in lines
    # an unmarked hit carries no `event` on the wire
    assert "event" not in plain.model_dump() and '"event"' not in plain.model_dump_json()


@pytest.mark.asyncio
async def test_teammate_marked_row_in_home_names_writer_and_clause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A teammate's row in the caller's own namespace prints in the own format, which names
    no writer: once out of date it names its writer, and the legend says a line with `by=`
    is a teammate's. The caller's own marked row prints neither. The writer is read from
    the hit as served (`_with_ids(_hit(r), r)`)."""
    _sign_in(monkeypatch)
    rows = [
        _row("auth", json.dumps("Auth refactor waits on PR #12."), actor="human:ana"),
        _row("login", json.dumps("Login waits on PR #12.")),
    ]
    _flags_by_key(monkeypatch, {"auth": _flag("human:ana"), "login": _flag()})
    out = await _for_file(monkeypatch, rows)
    lines = out.rendered.splitlines()
    assert lines[1] == f"{served_label.OUT_OF_DATE_PART}{served_label.OTHERS_CLAUSE}."
    assert lines[2:] == [
        f"- auth by=human:ana: {_OUT_OF_DATE} Auth refactor waits on PR #12.",
        f"- login: {_OUT_OF_DATE} Login waits on PR #12.",
    ]
    # the caller's own marked row alone: no writer, no clause
    _flags_by_key(monkeypatch, {"login": _flag()})
    out = await _for_file(monkeypatch, rows[1:])
    assert out.rendered.splitlines()[1:] == [
        f"{served_label.OUT_OF_DATE_PART}.",
        f"- login: {_OUT_OF_DATE} Login waits on PR #12.",
    ]


def test_the_budget_charges_the_writer_and_the_clause(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a block printing a teammate's out-of-date line passes its budget: the
    writer and the legend's clause are charged where they print."""
    _sign_in(monkeypatch)
    hits = [
        _row(f"k{i}", json.dumps("r" * (30 + 41 * i % 150)), event=_flag("human:ana").model_dump())
        for i in range(5)
    ] + [_row(f"p{i}", json.dumps("p" * 40)) for i in range(3)]
    for budget in range(60, 500):
        text, tokens, truncated = mff.render_block("src/a.cpp", hits, budget, home="ns")
        assert len(text) <= budget * mff.CHARS_PER_TOKEN and tokens <= budget, budget
        assert served_label.OTHERS_CLAUSE in text or "by=human:ana" not in text


@pytest.mark.asyncio
async def test_listing_line_prints_label_and_writer(monkeypatch: pytest.MonkeyPatch) -> None:
    """The review brief lists a teammate's out-of-date trunk row with its label and its
    writer, as facts: its header has no place for a legend."""
    _sign_in(monkeypatch)
    rows = [_row("auth", json.dumps("Auth refactor waits on PR #12."), actor="human:ana")]

    async def merged(*_a: Any, **_k: Any) -> tuple[list[dict[str, Any]], bool, int]:
        return [dict(r, namespace="code-repo") for r in rows], False, 0

    monkeypatch.setattr(mff, "_merged_rows", merged)
    _flags_by_key(monkeypatch, {"auth": _flag("human:ana")})
    listed, _ = await mff.listing_rows(
        MemoryForFileInput(org="o", namespace="ns", path="src/a.cpp")
    )
    assert listed[0]["event"]["writer"] == "human:ana"
    assert mff.listing_line(listed[0]) == (
        f"- auth by=human:ana: {_OUT_OF_DATE} Auth refactor waits on PR #12."
    )


def test_taken_up_marked_row_prints_legend(monkeypatch: pytest.MonkeyPatch) -> None:
    """A taken-up row prints outside the budget; its out-of-date label is still explained,
    with the clause on a server with sign-in, since its head names its writer."""
    _sign_in(monkeypatch)
    taken = _row(
        "auth",
        json.dumps("Auth refactor waits on PR #12."),
        namespace="team-pay",
        actor="human:ana",
        taken_up=True,
        event=_flag("human:ana").model_dump(),
    )
    lines = _lines([taken])
    assert lines[1] == f"{served_label.OUT_OF_DATE_PART}{served_label.OTHERS_CLAUSE}."
    assert lines[2].startswith('- Team rule (namespace "team-pay", by ana, ')
    assert f": {_OUT_OF_DATE} Auth refactor waits on PR #12. [id: auth]" in lines[2]


@pytest.mark.asyncio
async def test_marked_row_is_labelled_under_clickhouse_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row read from ClickHouse holds its status as `status_text` only: the event read
    still sees it served and flags it. A failing event read keeps the block, unlabelled."""
    import hashlib

    from server.memory.store import event_refs
    from server.observability import degradations
    from tests.unit.event_ref_fakes import WIDGETS_TAG, pr_12_merged

    text = json.dumps("Auth refactor waits on PR #12.")
    row = _row(
        "auth",
        text,
        namespace="ns",
        tags=[WIDGETS_TAG],
        files=[],
        user_id="-",
        content_sha256=hashlib.sha256(text.encode()).hexdigest(),
        verified_by="",
        verified_sha256="",
        verified_at=None,
        status_text="active",
    )
    del row["status"]
    _sign_in(monkeypatch, on=False)  # one user's server: its rows name no writer
    pr_12_merged(monkeypatch, [row])

    async def unknown(_org: str, rows: list[dict[str, Any]]) -> list[str]:
        return ["unknown"] * len(rows)

    monkeypatch.setattr(mff, "guidance_code_states", unknown)
    out = await _for_file(monkeypatch, [dict(row)])
    assert out.hits[0].event is not None and out.hits[0].event.ref == "#12"
    assert f"- auth: {_OUT_OF_DATE} Auth refactor waits on PR #12." in out.rendered

    async def down(_org: str, _keys: list[tuple[str, str]]) -> list[dict[str, Any]]:
        raise RuntimeError("refs table down")

    monkeypatch.setattr(event_refs, "cued_for_memories", down)
    degradations.begin()
    out = await _for_file(monkeypatch, [dict(row)])
    assert out.hits[0].event is None
    assert out.rendered.splitlines()[1] == "- auth: Auth refactor waits on PR #12."
    assert any(n.startswith("use_guidance: event_state_unknown") for n in degradations.current())
