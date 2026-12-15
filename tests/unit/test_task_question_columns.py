"""Migration 248's computed question columns of `loom.tasks` and the statements that read
them, as real SQL on clickhouse-local: the columns compute from a question's brief and read
'' on a task of another kind, a version insert of `TASK_FIELDS` still lands while one that
names a computed column is refused, and the question reads (a run's open questions, a
run's questions, a namespace's open questions for a person, the counts, and `task.list` /
`task.counts` with `for_me`) answer the rows they should."""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path
from typing import Any

import pytest

from server.tasks.store import questions as store
from server.tasks.store import repo
from tests.unit import clickhouse_local

pytestmark = pytest.mark.skipif(
    clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary"
)

ORG = "o"
MAYA, SAM = "human:maya@loom.test", "human:sam@loom.test"
_COMPUTED = re.compile(
    r"\n\s+`q_\w+` String MATERIALIZED [^\n]*|\n\s+INDEX q_run_id_bloom_idx[^\n]*"
)


def _before_248() -> str:
    """`loom.tasks` as it was before migration 248."""
    before = _COMPUTED.sub("", clickhouse_local.ddl("tasks"))
    assert "q_" not in before
    # The column list now ends with the row before the removed lines.
    return re.sub(r",\s*\n\)\nENGINE", "\n)\nENGINE", before)


@pytest.fixture
def ch(tmp_path: Path) -> clickhouse_local.KeptCH:
    db = clickhouse_local.KeptCH(tmp_path, _before_248(), clickhouse_local.ddl("task_inboxes"))
    db.create(*clickhouse_local.migration("248_tasks_question_columns.sql"))
    return db


def _inbox(name: str, owner: str) -> dict[str, Any]:
    return {"org": ORG, "inbox": name, "owner_agent": "questions", "owner_namespace": owner}


def _row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": ORG,
        "inbox": "questions-team",
        "namespace": "team",
        "task_id": str(uuid.uuid4()),
        "kind": "question",
        "status": "blocked",
        "title": "Which image?",
        "brief": "{}",
        "from_agent": "claude-code",
        "from_subject": "sa:runner",
        "version": 1,
        "created_at": "2026-06-01 12:00:00",
        "is_deleted": 0,
    }
    row.update(over)
    return row


def _question(run_id: str = "run-1", addressed_to: str = "", **over: Any) -> dict[str, Any]:
    brief = {"v": 1, "run_id": run_id, "run_namespace": "team", "addressed_to": addressed_to}
    return _row(brief=json.dumps(brief), **over)


async def test_the_columns_compute_from_a_question_brief_alone(
    ch: clickhouse_local.KeptCH,
) -> None:
    q = _question(addressed_to=MAYA)
    # A task of another kind with the same brief computes nothing.
    other = _row(kind="chore", inbox="questions-team", brief=q["brief"])
    await ch.insert("loom.tasks", [q, other])
    rows = await ch.query_all(
        "SELECT toString(task_id) AS id, q_run_namespace, q_run_id, q_addressed_to "
        "FROM loom.tasks FINAL ORDER BY kind DESC"
    )
    assert rows == [
        {
            "id": q["task_id"],
            "q_run_namespace": "team",
            "q_run_id": "run-1",
            "q_addressed_to": MAYA,
        },
        {"id": other["task_id"], "q_run_namespace": "", "q_run_id": "", "q_addressed_to": ""},
    ]
    indexes = await ch.query_all(
        "SELECT name, type FROM system.data_skipping_indices "
        "WHERE database = 'loom' AND table = 'tasks'"
    )
    assert {"name": "q_run_id_bloom_idx", "type": "bloom_filter"} in indexes


async def test_a_version_insert_of_task_fields_lands_and_a_computed_column_is_refused(
    ch: clickhouse_local.KeptCH,
) -> None:
    assert not {"q_run_namespace", "q_run_id", "q_addressed_to"} & set(repo.TASK_FIELDS)
    await ch.insert("loom.tasks", [_question()])
    with pytest.raises(Exception, match="q_addressed_to"):
        await ch.insert("loom.tasks", [{**_question(), "q_addressed_to": MAYA}])


async def test_the_question_reads_answer_their_rows(ch: clickhouse_local.KeptCH) -> None:
    mayas = _question(addressed_to=MAYA, created_at="2026-06-01 12:00:01")
    anyones = _question(created_at="2026-06-01 12:00:02")
    answered = _question(status="done", created_at="2026-06-01 12:00:03")
    other_run = _question(run_id="run-2", created_at="2026-06-01 12:00:04")
    elsewhere = _question(namespace="ops", inbox="questions-ops", created_at="2026-06-01 12:00:05")
    chore = _row(kind="chore", inbox="team-work")
    # A later version of Maya's question, deleted, hides the earlier one.
    gone = _question(created_at="2026-06-01 12:00:06")
    await ch.insert("loom.tasks", [mayas, anyones, answered, other_run, elsewhere, chore, gone])
    await ch.insert("loom.tasks", [{**gone, "version": 2, "is_deleted": 1}])
    # The reads by namespace read the question inboxes it owns; a question the team's
    # inbox does not hold, though it names the team, is not one of them.
    await ch.insert(
        "loom.task_inboxes",
        [
            _inbox("questions-team", "team"),
            _inbox("questions-ops", "ops"),
            _inbox("team-work", "team"),
        ],
    )
    stray = _question(run_id="run-9", inbox="questions-unowned", created_at="2026-06-01 12:00:07")
    await ch.insert("loom.tasks", [stray])

    # A run's questions in every inbox, the one another namespace's people answer too.
    open_rows = await store.open_for_run(ORG, "team", "run-1", limit=10, ch=ch)
    assert [r["task_id"] for r in open_rows] == [
        mayas["task_id"],
        anyones["task_id"],
        elsewhere["task_id"],
    ]
    asked = await store.for_run(ORG, "team", "run-1", ch=ch)
    assert [r["task_id"] for r in asked] == [
        elsewhere["task_id"],
        answered["task_id"],
        anyones["task_id"],
        mayas["task_id"],
    ]
    assert asked[-1]["q_addressed_to"] == MAYA

    for_sam = await store.open_for_namespace(ORG, "team", [SAM], limit=10, ch=ch)
    assert {r["task_id"] for r in for_sam} == {anyones["task_id"], other_run["task_id"]}
    for_maya = await store.open_for_namespace(ORG, "team", [MAYA], limit=10, ch=ch)
    assert len(for_maya) == 3 and "title" not in for_maya[0] and "brief" not in for_maya[0]
    assert len(await store.open_for_namespace(ORG, "team", [MAYA], limit=2, ch=ch)) == 2
    assert len(await store.open_for_namespace(ORG, "team", [], limit=10, ch=ch)) == 2

    counts = await store.question_counts(ORG, ["team", "ops"], [SAM], ch=ch)
    assert [(r["namespace"], r["for_me"], r["n"]) for r in counts] == [
        ("ops", 1, 1),
        ("team", 0, 1),
        ("team", 1, 2),
    ]
    assert await store.question_counts(ORG, [], [SAM], ch=ch) == []

    listed = await repo.list_tasks(ORG, inbox="questions-team", for_me=[SAM], ch=ch)
    assert mayas["task_id"] not in {r["task_id"] for r in listed}
    listed = await repo.list_tasks(ORG, inbox="questions-team", for_me=[], ch=ch)
    assert {r["task_id"] for r in listed} == {
        anyones["task_id"],
        answered["task_id"],
        other_run["task_id"],
    }
    projected = await repo.list_tasks(
        ORG, inbox="questions-team", fields=["q_addressed_to", "title"], ch=ch
    )
    assert {r["q_addressed_to"] for r in projected} == {MAYA, ""}
    by_inbox = await repo.inbox_counts(ORG, namespace="team", me=[SAM], ch=ch)
    assert sorted((r["inbox"], r["status"], r["for_me"], r["n"]) for r in by_inbox) == [
        ("questions-team", "blocked", 0, 1),
        ("questions-team", "blocked", 1, 2),
        ("questions-team", "done", 1, 1),
        ("questions-unowned", "blocked", 1, 1),
        ("team-work", "blocked", 1, 1),
    ]
