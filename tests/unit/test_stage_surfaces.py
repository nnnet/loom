"""Every surface that serves a memory reads its stage the same way: memory.get and the
list carry `said_by` and `stage`, the listing filters on the SQL twin, the stack and session
start leave undecided rows out, and the loom_search lines print one label under one legend.
Statements run on clickhouse-local against the real `loom.memory` table."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_search import MemorySearchOutput
from server.memory.domain import memory_stage, served_label
from server.memory.store.rows import Identity, MemoryRow
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

ASSISTANT = ["source:claude-code", "source_role:assistant"]
HEDGE = " — floated by the assistant; the user said maybe later"
needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")


def _insert(*rows: tuple[str, str, list[str], int, int]) -> str:
    """`loom.memory` rows: (key, memory_type, tags, pinned, recall_count), each value the
    key's text with the hedge, as memory.set encodes it."""
    values = ", ".join(
        f"('o', 'ns', 'x', '-', '-', '{key}', '{mtype}', '{json.dumps(key + HEDGE)}', {tags}, "
        f"1, {pinned}, {recalls})"
        for key, mtype, tags, pinned, recalls in rows
    )
    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
        f"memory_type, value, tags, version, pinned, recall_count) VALUES {values}"
    )


ROWS = _insert(
    ("idea", "preference", ASSISTANT, 0, 3),
    ("pinned_idea", "decision", [*ASSISTANT, "decision:proposed"], 1, 3),
    ("direct", "semantic", [], 0, 3),
    ("adopted", "decision", memory_stage.adopted_tags([*ASSISTANT, "decision:proposed"]), 0, 3),
)


@pytest.fixture
async def kept(tmp_path: Path) -> KeptCH:
    kept = KeptCH(tmp_path, ddl("memory"), ddl("memory_usage_totals"), ddl("memory_reinforcement"))
    await kept.execute(ROWS)
    return kept


@needs_clickhouse
async def test_list_undecided_only_where(kept: KeptCH) -> None:
    from server.memory.store import reads

    ident = Identity(org="o", namespace="ns", agent="x")
    rows = await reads.list_by_namespace(ident, scope=WHOLE_NAMESPACE, undecided_only=True, ch=kept)
    assert [r.memory_key for r in rows] == ["idea"]
    count = await reads.count_by_namespace(
        ident, scope=WHOLE_NAMESPACE, undecided_only=True, ch=kept
    )
    assert count == 1
    others = await reads.list_by_namespace(
        ident, scope=WHOLE_NAMESPACE, exclude_undecided=True, ch=kept
    )
    assert sorted(r.memory_key for r in others) == ["adopted", "direct", "pinned_idea"]


@needs_clickhouse
async def test_the_stack_serves_no_undecided_row(
    kept: KeptCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.api.models_lifecycle import MemoryStackInput
    from server.memory.app import stack

    async def same_rows(_org: str, rows: list[Any]) -> tuple[list[Any], int]:
        return rows, 0

    async def no_guidance(_org: str, rows: list[Any]) -> tuple[list[Any], list[Any], list[Any]]:
        return [None] * len(rows), [None] * len(rows), [None] * len(rows)

    monkeypatch.setattr(stack, "current_file_rows", same_rows)
    monkeypatch.setattr(stack, "recall_guidance_with_events", no_guidance)
    fill = stack._StackFill(budget=4000)
    await stack._stack_recent(kept, MemoryStackInput(org="o", namespace="ns", agent="x"), fill)
    served = {e.memory_key: e.value for e in fill.entries}
    # the pinned idea is the pinned section's; the recent one leaves the idea out
    assert sorted(served) == ["adopted", "direct"]
    # every row the stack serves prints the option alone (`decided_value`)
    assert served == {"adopted": json.dumps("adopted"), "direct": json.dumps("direct")}


def _row(**kw: Any) -> MemoryRow:
    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "ns",
        "agent": "a",
        "memory_key": "idea",
        "memory_type": "decision",
        "user_id": "-",
        "session_id": "-",
        "pinned": False,
        "expires_at": None,
        "value": "Move CI caching to a Redis sidecar" + HEDGE,
        "confidence": 1,
        "version": 1,
        "created_at": datetime.now(UTC).replace(tzinfo=None),
        "memory_id": "11111111-1111-1111-1111-111111111111",
        "tags": [*ASSISTANT, "decision:proposed"],
    }
    return MemoryRow(**(fields | kw))


def test_memory_get_carries_stage_and_kept_tags() -> None:
    from server.memory.app.get_output import row_output

    def get(row: MemoryRow) -> Any:
        return row_output(row, sha="a" * 64, canonical_key=None, duplicate_of="", superseded_by="")

    out = get(_row())
    assert (out.said_by, out.stage) == ("assistant", "undecided")
    assert out.kept_tags == memory_stage.adopted_tags(_row().tags)
    # the JSON value is the stored text: `stage` says how to read it
    assert out.value == "Move CI caching to a Redis sidecar" + HEDGE
    # a pinned idea reads decided and still carries the tags a person's edit keeps
    pinned = get(_row(pinned=True))
    assert pinned.stage == "decided" and pinned.kept_tags == out.kept_tags
    decided = get(_row(tags=[*ASSISTANT[:1], "source_role:user"]))
    assert (decided.said_by, decided.stage, decided.kept_tags) == ("user", "decided", [])


def _plain_lines(hits: list[dict[str, Any]]) -> list[str]:
    from server.transport.mcp_tools import _memory_section_lines

    return _memory_section_lines({}, hits, 10)


def test_loom_search_lines_print_one_label_under_one_legend() -> None:
    guidance = {"next_step": "validate_lead"}
    hits = [
        {
            "memory_key": "ci_cache_redis_sidecar",
            "namespace": "app",
            "memory_type": "decision",
            "content_excerpt": "Move CI caching to a Redis sidecar" + HEDGE,
            "stage": "undecided",
            "said_by": "assistant",
            "use_guidance": guidance,
        },
        {
            "memory_key": "pinned_idea",
            "namespace": "app",
            "memory_type": "decision",
            "content_excerpt": "Pin exact versions" + HEDGE,
            "stage": "decided",
            "said_by": "assistant",
            "use_guidance": guidance,
        },
        {
            "memory_key": "other_idea",
            "namespace": "app",
            "memory_type": "preference",
            "content_excerpt": "Squash every merge",
            "stage": "undecided",
            "said_by": "assistant",
        },
    ]
    lines = _plain_lines(hits)
    assert lines[:3] == [
        "\nMemory hits:",
        served_label.legend(["(undecided, said=assistant)"]),
        "  - [ci_cache_redis_sidecar] (ns=app) (undecided, said=assistant) "
        "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later",
    ]
    # a decided row prints the option alone, with its step
    assert lines[3] == "  - [pinned_idea] (ns=app) Pin exact versions [use: validate_lead]"
    assert sum(served_label.SAID_PART in line for line in lines) == 1
    # no label, no legend
    assert not any("undecided" in line for line in _plain_lines(hits[1:2]))


# --- the rendered examples of the design ----------------------------------------------
# The Redis-sidecar idea a Claude Code session stored in namespace `app`, and the
# surfaces that print it, word for word. Two departures from the design's text: a line
# printed from a search hit shows its excerpt, the stored JSON text with the key after it
# (`build_excerpt`), as before labels; and a decisions line always names its writer
# (`by=`), so that section's legend carries the writer clause, which the raw reply keeps
# after the memories section's legend.

_REDIS = "ci_cache_redis_sidecar"
_IDEA = "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later"
_IDEA_TAGS = ["source:claude-code", "decision", "decision:proposed", "source_role:assistant"]
_RUN = "Run the unit suite with pytest -x -q before each commit"
_SAID = "(undecided, said=assistant)"
L = (
    "undecided: put forward, never decided; said=assistant: said by the assistant, adopted "
    "by no user turn; lines marked undecided are not rules: ask the user before acting on one."
)
L_WRITER = L.replace(
    "adopted by no user turn;",
    "adopted by no user turn (by names whose session saved it, not who said it);",
)
CI = ".github/workflows/ci.yml"
_CI_HEAD = f"Loom: 1 memory anchored to {CI} — read before editing:"


def _excerpt(value: str, key: str) -> str:
    """A search hit's excerpt of a string value: its JSON text, then the key."""
    return f"{json.dumps(value)} (#{key})"


def _hit(key: str, memory_type: str, value: str, said_by: str = "assistant") -> Any:
    return SimpleNamespace(
        namespace="app",
        memory_key=key,
        memory_type=memory_type,
        content_excerpt=_excerpt(value, key),
        source="fact",
        _row_tags=(),
        source_resource_id="",
        rank_score=0.9,
        temporal_anchor="2026-12-09",
        valid_at="",
        stage="undecided",
        said_by=said_by,
    )


def _alice() -> Any:
    from tests.unit.principals import principal

    return principal(
        "writer", namespaces=("app",), subject="alice@example.com", service_account=False
    )


async def _task_pack(monkeypatch: pytest.MonkeyPatch) -> Any:
    """context.pack (`mode=task`) over a search that answers the idea and an assistant-only
    preference, both written by the reader; the idea has no decision record."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.app.provenance import writer_actor
    from tests.unit.checked_pack_fakes import install_pack_target
    from tests.unit.principals import acting_as

    async def _empty(*a: Any, **k: Any) -> Any:
        return SimpleNamespace(rendered="", blocks=[], entries=[], matches=[], truncated=False)

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.procedure.handle_procedure_match",
    ):
        install_pack_target(monkeypatch, target, _empty)
    hits = [
        _hit("test_run_before_commit", "preference", _RUN),
        _hit(_REDIS, "decision", _IDEA),
    ]

    async def _search(*a: Any, **k: Any) -> Any:
        return MemorySearchOutput.model_construct(
            results=hits,
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    async def _no_records(*a: Any, **k: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    monkeypatch.setattr("server.memory.app.decision._decision_records", _no_records)
    with acting_as(_alice()):
        mine = writer_actor()

        async def _actors(org: str, keys: Any, **kw: Any) -> Any:
            row = {"agent": "a", "user_id": "-", "session_id": "-", "actor": mine}
            return {("app", h.memory_key): [row] for h in hits}

        monkeypatch.setattr("server.memory.store.actors_by_key", _actors)
        return await handle_context_pack(
            ContextPackInput(org="o", namespace="app", agent="a", query="ci cache", mode="task")
        )


async def test_rendered_examples(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.memory.app import for_file
    from server.memory.app.ask.reader_render import render_reader_block

    assert served_label.legend([_SAID]) == L
    assert served_label.legend([_SAID], writer_shown=True) == L_WRITER

    # 1 and 2: the task pack's decisions and memories sections
    out = await _task_pack(monkeypatch)
    decision = f"- [app/{_REDIS} by=human:alice@example.com] {_SAID} {_excerpt(_IDEA, _REDIS)}"
    assert out.sections["decisions"] == f"{L_WRITER}\n{decision}"
    memory = f"- [memory:app/test_run_before_commit date=2026-12-09] {_SAID} {json.dumps(_RUN)}"
    assert out.sections["memories"] == f"{L}\n{memory}"
    # the raw reply prints each legend part once: the decisions section keeps only the
    # said part with the writer clause, which the memories legend did not print
    said_writer = served_label.SAID_PART + served_label.WRITER_CLAUSE
    assert f"<memories>\n{L}\n{memory}\n</memories>" in out.rendered
    assert f"<decisions>\n{said_writer}.\n{decision}\n</decisions>" in out.rendered

    # 3 and 8: loom_search plain lines
    redis = {
        "memory_key": _REDIS,
        "namespace": "app",
        "memory_type": "decision",
        "content_excerpt": _excerpt(_IDEA, _REDIS),
        "created_at": "2026-12-09",
        "stage": "undecided",
        "said_by": "assistant",
        "use_guidance": {"next_step": "validate_lead"},
    }
    assert _plain_lines([redis]) == [
        "\nMemory hits:",
        L,
        f"  - [{_REDIS}] (ns=app) {_SAID} {_excerpt(_IDEA, _REDIS)}",
    ]
    squash = "Squash-merge every pull request — floated by the user"
    user_idea = redis | {
        "memory_key": "merge_squash_all",
        "memory_type": "preference",
        "content_excerpt": _excerpt(squash, "merge_squash_all"),
        "said_by": "user",
    }
    assert _plain_lines([user_idea]) == [
        "\nMemory hits:",
        "undecided: put forward, never decided; lines marked undecided are not rules: ask the "
        "user before acting on one.",
        f"  - [merge_squash_all] (ns=app) (undecided) {_excerpt(squash, 'merge_squash_all')}",
    ]

    # 4: the reader block
    assert render_reader_block([redis]) == (
        f"{L}\n\n[2026-12-09] [{_REDIS}] (decision) {_SAID} {_excerpt(_IDEA, _REDIS)}"
    )

    # 5 and 6: the pre-edit block, an own row and a teammate's
    row = {
        "memory_key": _REDIS,
        "namespace": "app",
        "memory_type": "decision",
        "tags": _IDEA_TAGS,
        "value": json.dumps(_IDEA),
        "source_resource_id": "",
        "actor": "human:dana",
        "updated_at": datetime(2026, 12, 9, 12),
    }
    now = datetime(2026, 12, 12, 12)
    own, _, _ = for_file.render_block(CI, [row], 10_000, home="app", now=now)
    assert own == f"{_CI_HEAD}\n{L}\n- {_REDIS}: {_SAID} {_IDEA}"
    team, _, _ = for_file.render_block(
        CI, [row | {"namespace": "code-repo"}], 10_000, home="app", now=now
    )
    assert team.splitlines()[:3] == [
        _CI_HEAD,
        L_WRITER,
        f"- Team memory (by dana, 3 days ago): {_SAID} {_IDEA} [id: {_REDIS}]",
    ]
    assert team.splitlines()[3].startswith("- A team decision wrong or outdated?")


@needs_clickhouse
@pytest.mark.parametrize("pinned", [False, True])
async def test_rendered_examples_at_session_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned: bool
) -> None:
    """Session start prints no line for the idea; pinned, it prints the option alone (9)."""
    from server.memory import store as memory_repo
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.app.provenance import writer_actor
    from tests.unit.principals import acting_as

    class _DeadCH:
        def __getattr__(self, _n: str) -> Any:
            async def _boom(*a: Any, **k: Any) -> Any:
                raise RuntimeError("no ClickHouse in a unit test")

            return _boom

    monkeypatch.setattr("server.core.ch._ch", _DeadCH())
    kept = KeptCH(tmp_path, ddl("memory"))
    listing = memory_repo.list_by_namespace

    async def _list(ident: Any, **kw: Any) -> list[Any]:
        return await listing(ident, ch=kept, **kw)

    monkeypatch.setattr(memory_repo, "list_by_namespace", _list)
    with acting_as(_alice()):
        await kept.execute(
            "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
            "memory_type, value, tags, version, status, pinned, created_at, actor) VALUES "
            f"('o', 'app', 'a', '-', '-', '{_REDIS}', 'decision', '{json.dumps(_IDEA)}', "
            f"{_IDEA_TAGS}, 1, 'active', {int(pinned)}, '2026-12-09 10:00:00', "
            f"'{writer_actor()}')"
        )
        out = await handle_context_pack(
            ContextPackInput(org="o", namespace="app", agent="a", mode="startup", top_k=5)
        )
    expected = f"- [memory:app/{_REDIS} date=2026-12-09] Move CI caching to a Redis sidecar"
    assert out.sections.get("memories", "") == (expected if pinned else "")
