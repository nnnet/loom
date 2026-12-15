"""A user erasure of the tasks that name a person: every row version of a reminder whose
brief names the user under any of their spellings goes, and so does every version of a
question addressed to them or posted by their token; a reminder or question of others
and a task of another kind stay, and the step runs under the lease the namespace's task
erasure holds. The deletes run as real SQL on clickhouse-local."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.core.errors import BackendUnavailableError
from server.erasure.app import saga_steps
from server.erasure.store import steps_ledgers as ledger_steps
from server.erasure.store.census import _CENSUS
from server.erasure.store.predicates import PERSON_TASKS, REMINDER_ACCOUNTS, label_actors
from server.observability.budget_notifications import writer_lease_name
from server.tasks.domain.questions import QUESTION_KIND
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_SUBJECT
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

sql = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

NAMED = f"SELECT count() AS n FROM loom.tasks WHERE org = 'o' AND {REMINDER_ACCOUNTS}"
T1, T2, T3, T4 = (f"00000000-0000-0000-0000-00000000000{n}" for n in (1, 2, 3, 4))


def _versions(*rows: str) -> str:
    """Every version in one part, not folded on insert: the test reads each version."""
    return (
        "INSERT INTO loom.tasks (org, inbox, namespace, task_id, kind, status, blocked_on,"
        " title, brief, from_agent, from_subject, version) SETTINGS optimize_on_insert = 0"
        " VALUES " + ", ".join(rows)
    )


def _version(
    task_id: str,
    version: int,
    *,
    accounts: tuple[str, ...],
    kind: str = REMINDER_KIND,
    status: str = "blocked",
    org: str = "o",
) -> str:
    brief = json.dumps({"objective": "Review what waits.", "accounts": list(accounts)})
    return (
        f"('{org}', 'support-reviews', 'support', '{task_id}', '{kind}', '{status}', 'human',"
        f" 'What waits in support', '{brief}', 'namespace_reminder', '{REMINDER_SUBJECT}',"
        f" {version})"
    )


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """The leases the step took, each granted."""
    taken: list[tuple[str, dict[str, Any]]] = []

    @asynccontextmanager
    async def holding(name: str, **kwargs: Any) -> AsyncIterator[bool]:
        taken.append((name, kwargs))
        yield True

    monkeypatch.setattr(ledger_steps.leases, "holding", holding)
    return taken


@sql
async def test_a_user_erasure_deletes_reminders_that_name_the_user(
    tmp_path: Path, held: list[tuple[str, dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a row version that names the account survives: the saga's step folds
    the user's spellings, so a subject written with upper-case letters and a second
    spelling the directory ties to the user both match the lower-cased brief."""
    ch = KeptCH(
        tmp_path,
        ddl("tasks"),
        _versions(
            # Names erin under her subject: the posted version and the cancelled one go.
            _version(T1, 1, accounts=("alice@example.com", "erin@example.com")),
            _version(T1, 2, accounts=("alice@example.com", "erin@example.com"), status="cancelled"),
            # Names erin under her second spelling.
            _version(T2, 1, accounts=("erin.jones",)),
            # Names others only.
            _version(T3, 1, accounts=("alice@example.com",)),
        ),
    )

    async def spellings(org: str, user_id: str) -> list[str]:
        assert (org, user_id) == ("o", "Erin@Example.com")
        return ["Erin@Example.com", "Erin.Jones"]

    monkeypatch.setattr("server.auth.aliases.spellings", spellings)
    monkeypatch.setattr("server.erasure.store.mutations._default_client", lambda: ch)
    erin = {"spellings": ["erin.jones", "erin@example.com"]}
    assert (await ch.query_one(NAMED, erin))["n"] == 3

    await saga_steps._step_delete_person_tasks_by_user("o", "Erin@Example.com")

    assert (await ch.query_one(NAMED, erin))["n"] == 0
    rows = await ch.query_all("SELECT toString(task_id) AS id, version FROM loom.tasks")
    assert [(r["id"], r["version"]) for r in rows] == [(T3, 1)]
    assert [name for name, _ in held] == [writer_lease_name("o")]


@sql
async def test_a_reminder_that_names_others_is_kept(
    tmp_path: Path, held: list[tuple[str, dict[str, Any]]]
) -> None:
    """Fails when the step deletes by kind alone, by a substring of an account, by a
    name anywhere in the brief, or in another organization."""
    ch = KeptCH(
        tmp_path,
        ddl("tasks"),
        _versions(
            _version(T1, 1, accounts=("alice@example.com",)),
            # An account that only contains the spelling.
            _version(T2, 1, accounts=("erin@example.com.au",)),
            # A task of another kind whose brief lists the user is not a reminder.
            _version(T3, 1, accounts=("erin@example.com",), kind="review"),
            # Another organization's reminder that names the same spelling.
            _version(T4, 1, accounts=("erin@example.com",), org="other"),
        ),
    )
    assert await ledger_steps.delete_person_tasks_by_user("o", ["erin@example.com"], ch=ch) == 0
    rows = await ch.query_all("SELECT toString(task_id) AS id FROM loom.tasks ORDER BY id")
    assert [r["id"] for r in rows] == [T1, T2, T3, T4]
    # An organization with no reminder task: the step counts zero and runs no mutation.
    empty = KeptCH(tmp_path / "empty", ddl("tasks"))
    assert await ledger_steps.delete_person_tasks_by_user("o", ["erin"], ch=empty) == 0


async def test_the_step_holds_the_tasks_writer_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the user step and the namespace step take different leases, or when
    the step deletes while the lease is not held: a task write in flight would land
    behind the mutation."""
    leases: list[tuple[str, dict[str, Any]]] = []
    granted = True

    @asynccontextmanager
    async def holding(name: str, **kwargs: Any) -> AsyncIterator[bool]:
        leases.append((name, kwargs))
        yield granted

    monkeypatch.setattr(ledger_steps.leases, "holding", holding)
    delete = AsyncMock(return_value=2)
    monkeypatch.setattr(ledger_steps, "delete_scoped", delete)
    monkeypatch.setattr(ledger_steps, "_delete_many", AsyncMock(return_value=0))
    ch = object()

    assert await ledger_steps.delete_person_tasks_by_user("o", ["b", "a", "b"], ch=ch) == 2
    await ledger_steps.delete_tasks_by_namespace("o", "support", ch=ch)
    user, namespace = leases
    assert user == namespace
    assert user[0] == writer_lease_name("o") and user[1]["wait_s"] == 30
    # One mutation by predicate, with the spellings sorted so a rerun finds its own.
    delete.assert_awaited_once_with(
        "loom.tasks",
        org="o",
        scope_where=PERSON_TASKS,
        params={"spellings": ["a", "b"], "label_actors": label_actors(["a", "b"])},
        ch=ch,
    )

    granted = False
    delete.reset_mock()
    with pytest.raises(BackendUnavailableError, match="not settled"):
        await ledger_steps.delete_person_tasks_by_user("o", ["a"], ch=ch)
    delete.assert_not_awaited()


def test_the_census_counts_what_the_step_deletes() -> None:
    """Fails when the user census of `loom.tasks` and the step read different
    predicates, or the step is not the row's owner in the user scope."""
    (row,) = [s for s in _CENSUS if s.table == "loom.tasks"]
    assert row.user_pred is PERSON_TASKS
    assert (row.owner("namespace"), row.owner("user_id")) == (
        "tasks.delete",
        "tasks.person_delete",
    )
    # One step of the user saga, after the stewardship scrub, which reads the user's
    # spellings too; the namespace saga has none, since `tasks.delete` takes every task
    # there.
    user = [name for name, _ in saga_steps.USER_STEPS]
    assert user.count("tasks.person_delete") == 1
    assert user.index("tasks.person_delete") > user.index("stewardship.scrub")
    assert "tasks.person_delete" not in {name for name, _ in saga_steps.NAMESPACE_STEPS}


def _question(
    task_id: str,
    version: int,
    *,
    addressed_to: str,
    poster: str,
    status: str = "blocked",
) -> str:
    brief = json.dumps(
        {
            "v": 1,
            "question": "Which retry policy?",
            "run_id": "r1",
            "run_namespace": "support",
            "addressed_to": addressed_to,
        }
    )
    return (
        f"('o', 'questions-support', 'support', '{task_id}', '{QUESTION_KIND}', '{status}',"
        f" 'human', 'Which retry policy?', '{brief}', 'agent-1', '{poster}', {version})"
    )


@sql
async def test_a_user_erasure_deletes_the_questions_that_name_the_user(
    tmp_path: Path, held: list[tuple[str, dict[str, Any]]]
) -> None:
    """Fails when a version of a question addressed to the user, or one their token posted
    under another case, survives, or when a question of someone else goes: the predicate
    reads the computed `q_addressed_to` and the poster's subject case-folded."""
    ch = KeptCH(
        tmp_path,
        ddl("tasks"),
        _versions(
            # Addressed to erin: the open version and the answered one go.
            _question(T1, 1, addressed_to="human:erin@example.com", poster="sa:factory"),
            _question(
                T1, 2, addressed_to="human:erin@example.com", poster="sa:factory", status="done"
            ),
            # Posted by erin's token, spelled with capitals; addressed to nobody.
            _question(T2, 1, addressed_to="", poster="Erin@Example.com"),
            # Someone else's.
            _question(T3, 1, addressed_to="human:alice@example.com", poster="alice@example.com"),
            # Another kind whose brief names erin as its addressee.
            _version(T4, 1, accounts=("alice@example.com",), kind="review"),
        ),
    )
    named = f"SELECT count() AS n FROM loom.tasks WHERE org = 'o' AND {PERSON_TASKS}"
    erin = ["erin@example.com"]
    params = {"spellings": erin, "label_actors": label_actors(erin)}
    assert (await ch.query_one(named, params))["n"] == 3

    assert await ledger_steps.delete_person_tasks_by_user("o", erin, ch=ch) == 3

    assert (await ch.query_one(named, params))["n"] == 0
    rows = await ch.query_all("SELECT toString(task_id) AS id FROM loom.tasks ORDER BY id")
    assert [r["id"] for r in rows] == [T3, T4]
