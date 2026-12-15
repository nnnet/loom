"""`loom tasks` (the Python SDK's command): `list` prints the tasks of an inbox or the
ones the caller posted, `show` prints one task with a weekly reminder's counts as lines,
`accept`, `complete`, `dismiss` and `reassign` move one, and `inboxes` lists inboxes.

These tests fail when a flag is sent under another field or a default hides a filter
the person gave, when a token overrides a flag or names another scope, when a filter the
op ignores beside `posted_by_me` is sent with it, when `complete` is sent without a
fence read or answered in the same run, sent again after the fence
was lost, or leaves a claim behind without saying so, when `dismiss` claims first, when
a missing id is told apart from one the caller may not read, when `show` drops a part of
the task or prints a stored control character, when a reminder's malformed brief raises,
when a refusal exits 0 or hides the server's code, and when a note of the answer reaches
standard output.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_args

import httpx
import pydantic
import pytest
from loom import cli, cli_proposals, cli_tasks
from loom.errors import LoomError
from loom.ops import OPS

from server.cli.login import SDK_COMMANDS
from server.memory.domain import reminders as memory_reminders
from server.tasks.api.models_task import (
    InboxListInput,
    InboxListOutput,
    InboxPayload,
    TaskAcceptInput,
    TaskClaimInput,
    TaskCompleteInput,
    TaskEventPayload,
    TaskGetInput,
    TaskGetOutput,
    TaskHistoryInput,
    TaskHistoryOutput,
    TaskListInput,
    TaskListOutput,
    TaskOutput,
    TaskPayload,
    TaskReasonInput,
    TaskReassignInput,
    TaskReassignOutput,
)
from server.tasks.domain import reminders as task_reminders
from server.tasks.domain.states import TERMINAL, TaskStatus
from server.tasks.store.rows import TASK_FIELDS
from tests.unit.cli_commands import parsed, session_of
from tests.unit.clock_fake import ManualClock
from tests.unit.test_cli_curator import _wired

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2027, 1, 15, 12, tzinfo=UTC).timestamp()
AT = "2027-01-15 09:00:00"
EARLIER = "2027-01-13 12:00:00"
TID = "0f8fad5b-d9cb-469f-a165-70867728950e"
MOVED = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
INBOX = "support-reviews"
TITLE = "Check the refund wording"
BEARER = "private-admin-bearer"
SCOPE = {"org": "acme", "namespace": "support"}
# What the session stamps on every call; a body that names another value keeps it.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
LIST, GET, HISTORY = cli_tasks.LIST_OP, cli_tasks.GET_OP, cli_tasks.HISTORY_OP
ACCEPT, CLAIM, COMPLETE = cli_tasks.ACCEPT_OP, cli_tasks.CLAIM_OP, cli_tasks.COMPLETE_OP
WONT_DO, REASSIGN, INBOXES = cli_tasks.WONT_DO_OP, cli_tasks.REASSIGN_OP, cli_tasks.INBOXES_OP
UNFINISHED = list(cli_tasks.OPEN_STATUSES)
COLUMNS = list(cli_tasks.LIST_FIELDS)
NOT_FOUND = "no task you can read has this id"
MORE = "more match than were listed: narrow the filters or raise --limit"
OUTCOME_USAGE = (
    'loom tasks complete: --outcome is a JSON object, such as \'{"issue_url": "https://..."}\'\n'
)
# The columns the op serves with every projected row, asked for or not.
IDENTITY_COLUMNS = ("org", "inbox", "task_id", "status", "version")


def _task(task_id: str = TID, **more: Any) -> dict[str, Any]:
    """A task as `task.get` serves it."""
    fields = {
        "org": "acme",
        "inbox": INBOX,
        "namespace": "support",
        "kind": "review",
        "priority": 2,
        "disclosure": "internal",
        "status": "todo",
        "title": TITLE,
        "from_agent": "planner",
        "created_at": AT,
        "updated_at": AT,
        "version": 1,
        **more,
    }
    return TaskPayload(task_id=task_id, **fields).model_dump(mode="json")


def _reminder(**more: Any) -> dict[str, Any]:
    """A weekly reminder as Loom posts it: blocked on a human, with no poster side."""
    fields = {
        "kind": task_reminders.REMINDER_KIND,
        "status": "blocked",
        "blocked_on": "human",
        "title": "Weekly reminder for support",
        "from_agent": task_reminders.REMINDER_AGENT,
        "from_subject": task_reminders.REMINDER_SUBJECT,
        **more,
    }
    return _task(**fields)


def _event(seq: int, event: str, ts: str, **more: Any) -> dict[str, Any]:
    fields = {"seq": seq, "task_id": TID, "inbox": INBOX, "event": event, "ts": ts, **more}
    return TaskEventPayload(**fields).model_dump(mode="json")


def _inbox(name: str, **more: Any) -> dict[str, Any]:
    fields = {
        "org": "acme",
        "inbox": name,
        "owner_agent": "reviewer",
        "owner_namespace": "support",
        "default_lease_seconds": 900,
        "max_attempts": 3,
        "max_defers": 5,
        "triage_escalate_after_seconds": 86_400,
        "created_at": AT,
        "updated_at": AT,
        "version": 1,
        **more,
    }
    return InboxPayload(**fields).model_dump(mode="json")


class _Server:
    """A deployment's nine task and inbox operations. Each body is read through the
    operation's input model and kept without the session's own identity, each answer is
    its output model's, and a write changes the task the next call reads. `refusals`
    refuses one operation while the others are served, and `extra` lays keys over one
    operation's answer."""

    def __init__(
        self,
        tasks: list[dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
        inboxes: list[dict[str, Any]] | None = None,
        elsewhere: list[dict[str, Any]] | None = None,
        truncated: bool = False,
    ) -> None:
        self.tasks = {t["task_id"]: t for t in tasks or []}
        self.events = events or []
        self.inboxes = inboxes or []
        # The inboxes of other namespaces that take the caller's posts.
        self.elsewhere = elsewhere or []
        self.truncated = truncated
        self.refusals: dict[str, tuple[int, dict[str, Any]]] = {}
        self.extra: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _move(self, task_id: str, **changes: Any) -> TaskOutput:
        moved = TaskPayload(**{**self.tasks[task_id], **changes})
        self.tasks[task_id] = moved.model_dump(mode="json")
        return TaskOutput(task=moved, seq=7)

    def _listing(self, body: dict[str, Any]) -> TaskListOutput:
        asked = TaskListInput.model_validate(body)
        assert asked.inbox or asked.posted_by_me, "the op refuses a call with neither"
        held = [
            t for t in self.tasks.values() if not asked.statuses or t["status"] in asked.statuses
        ]
        if asked.fields:
            names = dict.fromkeys([*asked.fields, *IDENTITY_COLUMNS])
            held = [{name: task[name] for name in names} for task in held]
        return TaskListOutput(tasks=held, truncated=self.truncated)

    def _write(self, op: str, body: dict[str, Any]) -> Any:
        if op == ACCEPT:
            accept = TaskAcceptInput.model_validate(body)
            priority = accept.priority or self.tasks[accept.task_id]["priority"]
            return self._move(accept.task_id, status="todo", priority=priority)
        if op == CLAIM:
            claim = TaskClaimInput.model_validate(body)
            fence = self.tasks[claim.task_id]["fence"] + 1
            return self._move(claim.task_id, status="in_progress", owner=claim.agent, fence=fence)
        if op == COMPLETE:
            done = TaskCompleteInput.model_validate(body)
            assert done.fence == self.tasks[done.task_id]["fence"], "a stale fence is refused"
            return self._move(done.task_id, status="done", outcome=done.outcome, owner="")
        if op == WONT_DO:
            closed = TaskReasonInput.model_validate(body)
            return self._move(closed.task_id, status="wont_do", reason=closed.reason)
        assert op == REASSIGN, op
        moved = TaskReassignInput.model_validate(body)
        original = self._move(moved.task_id, status="cancelled", reason=moved.reason).task
        copy = {"task_id": MOVED, "inbox": moved.to_inbox, "status": "todo"}
        replacement = original.model_copy(update={**copy, "parent_task_id": moved.task_id})
        return TaskReassignOutput(task=original, replacement=replacement)

    def _answer(self, op: str, body: dict[str, Any]) -> Any:
        if op == LIST:
            return self._listing(body)
        if op == GET:
            held = self.tasks.get(TaskGetInput.model_validate(body).task_id)
            return TaskGetOutput(found=held is not None, task=TaskPayload(**held) if held else None)
        if op == HISTORY:
            asked = TaskHistoryInput.model_validate(body)
            events = [TaskEventPayload(**e) for e in self.events[: asked.limit]]
            return TaskHistoryOutput(found=True, events=events)
        if op == INBOXES:
            listed = InboxListInput.model_validate(body)
            rows = [*self.inboxes, *(self.elsewhere if listed.mine_everywhere else [])]
            return InboxListOutput(inboxes=[InboxPayload(**row) for row in rows])
        return self._write(op, body)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        assert set(SESSION) <= set(body), body
        self.calls.append((op, {k: v for k, v in body.items() if SESSION.get(k) != v}))
        if op in self.refusals:
            status, detail = self.refusals[op]
            return httpx.Response(status, json={"detail": detail})
        answer = self._answer(op, body).model_dump(mode="json")
        return httpx.Response(200, json={**answer, **self.extra.get(op, {})})


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_proposals.time, "time", ManualClock(NOW).time)


def _run(
    capsys: pytest.CaptureFixture[str], *args: str, tail: tuple[str, ...] = ()
) -> tuple[int, str, str]:
    """Run `loom tasks <args> --namespace support --org acme <tail>`."""
    code = cli.main(["tasks", *args, "--namespace", "support", "--org", "acme", *tail])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _usage(capsys: pytest.CaptureFixture[str], *args: str) -> str:
    """What argparse says on standard error when it refuses `args` with exit 2."""
    with pytest.raises(SystemExit) as refused:
        _run(capsys, *args)
    assert refused.value.code == 2
    return capsys.readouterr().err


def _cells(text: str) -> list[list[str]]:
    """The lines of a listing, each split at two spaces or more."""
    return [re.split(r" {2,}", line.strip()) for line in text.split("\n") if line]


def _state_line(status: str, task_id: str = TID, inbox: str = INBOX, was: str = "") -> str:
    return f"{status}: {task_id} in {inbox}{was}  {TITLE}\n"


def test_the_command_is_in_both_command_lists() -> None:
    families = [name for name, _ in cli.FAMILIES]
    assert ("tasks", cli_tasks) in cli.FAMILIES and "tasks" in cli.COMMANDS
    assert families.index("tasks") > families.index("agent-use")
    listed = list(SDK_COMMANDS)
    assert listed.index("tasks") > listed.index("agent-use")
    assert len(SDK_COMMANDS["tasks"]) <= 200
    assert "`loom tasks --help`" in SDK_COMMANDS["tasks"]


def test_the_constants_are_the_servers_and_the_dashboards() -> None:
    assert cli_tasks.STATUSES == get_args(TaskStatus)
    assert set(cli_tasks.STATUSES) - set(cli_tasks.OPEN_STATUSES) == TERMINAL
    assert cli_tasks.REMINDER_KIND == task_reminders.REMINDER_KIND
    assert cli_tasks.SOURCES_WITHHELD == memory_reminders.SOURCES_WITHHELD
    assert cli_tasks.SOURCES_DELETE_AT == memory_reminders.SOURCES_DELETE_AT
    assert {LIST, GET, HISTORY, ACCEPT, CLAIM, COMPLETE, WONT_DO, REASSIGN, INBOXES} <= set(OPS)
    # A person's claim holds as long from a terminal as from the dashboard's Start.
    dashboard = (ROOT / "frontend/src/api/tasks.ts").read_text(encoding="utf-8")
    lease = re.search(r"PERSON_LEASE_SECONDS = ([0-9_]+);", dashboard)
    assert lease is not None and int(lease[1]) == cli_tasks.PERSON_LEASE_SECONDS
    scope = {**SCOPE, "task_id": TID}
    TaskClaimInput(**scope, lease_seconds=cli_tasks.PERSON_LEASE_SECONDS)
    TaskHistoryInput(**scope, limit=cli_tasks.HISTORY_LIMIT)
    with pytest.raises(pydantic.ValidationError):
        TaskHistoryInput(**scope, limit=cli_tasks.HISTORY_LIMIT + 1)
    assert set(cli_tasks.LIST_FIELDS) <= set(TASK_FIELDS)
    # The two refusals a lost fence arrives as are the ones the handlers raise.
    handlers = (ROOT / "server/tasks/app/transitions.py").read_text(encoding="utf-8")
    assert all(f'"{code}"' in handlers for code in cli_tasks.LOST_FENCE)


def test_the_help_of_the_family_and_of_each_action_is_the_module_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    text = cli_tasks.__doc__ or ""
    actions = ("list", "show", "accept", "complete", "dismiss", "reassign", "inboxes")
    for action in actions:
        assert f"  loom tasks {action} " in text, action
    left = ("loom call task.create", "loom call --list task.", "loom call task.list --help")
    for named in ("kinds=namespace_reminder", "--posted-by-me", *left):
        assert named in text
    for argv in (["tasks", "--help"], *(["tasks", action, "--help"] for action in actions)):
        with pytest.raises(SystemExit) as shown:
            cli.main(argv)
        assert shown.value.code == 0
        assert "loom call inbox.register" in capsys.readouterr().out


def test_list_sends_the_inbox_and_the_unfinished_statuses_and_prints_one_line_a_task(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [
        _task("t-todo", deadline="2027-01-20 00:00:00", created_at=EARLIER),
        _reminder(task_id="t-reminder"),
        _task("t-plain", status="in_progress", title="Write the summary"),
        # A blocked row that names nobody prints its status alone.
        _task("t-b", status="blocked", title="Wait"),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(rows))
    code, out, err = _run(capsys, "list", "--inbox", INBOX)
    assert (code, err) == (0, "")
    assert _cells(out) == [
        ["t-todo", "todo", INBOX, "2027-01-20T00:00:00", "2d", TITLE],
        ["t-reminder", "blocked on human", INBOX, "-", "3h", "Weekly reminder for support"],
        ["t-plain", "in_progress", INBOX, "-", "3h", "Write the summary"],
        ["t-b", "blocked", INBOX, "-", "3h", "Wait"],
    ]
    # Each column starts where the widest cell above or below it lets it.
    lines = out.split("\n")
    assert len({line.index(INBOX) for line in lines if line}) == 1
    assert len({line.index(row["title"]) for line, row in zip(lines, rows, strict=False)}) == 1
    # The statement reads the columns the lines print, and no brief.
    sent = {"inbox": INBOX, "statuses": UNFINISHED, "fields": COLUMNS}
    assert server.calls == [(LIST, {**SCOPE, **sent})]


def test_list_takes_statuses_all_posted_by_me_and_tokens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    inbox = ("--inbox", INBOX)
    code, _, err = _run(capsys, "list", *inbox, "--status", "done", "--status", "failed")
    assert (code, err) == (0, "")
    chosen = {"inbox": INBOX, "statuses": ["done", "failed"], "fields": COLUMNS}
    assert server.calls[-1] == (LIST, {**SCOPE, **chosen})
    code, _, _ = _run(capsys, "list", *inbox, "--all", "--limit", "5")
    assert code == 0
    assert server.calls[-1] == (LIST, {**SCOPE, "inbox": INBOX, "limit": 5, "fields": COLUMNS})
    code, _, _ = _run(capsys, "list", "--posted-by-me")
    posted = {"posted_by_me": True, "statuses": UNFINISHED, "fields": COLUMNS}
    assert code == 0 and server.calls[-1] == (LIST, {**SCOPE, **posted})
    # A token is typed from the op's body, before the options and after them.
    code, _, _ = _run(
        capsys, "list", "kinds=namespace_reminder", *inbox, tail=("newest_first=true",)
    )
    typed = {"kinds": ["namespace_reminder"], "newest_first": True}
    unfinished = {"inbox": INBOX, "statuses": UNFINISHED, "fields": COLUMNS}
    assert code == 0 and server.calls[-1] == (LIST, {**SCOPE, **unfinished, **typed})
    code, _, _ = _run(capsys, "list", *inbox, "statuses=done", "fields=title")
    named = {"inbox": INBOX, "statuses": ["done"], "fields": ["title"]}
    assert code == 0 and server.calls[-1] == (LIST, {**SCOPE, **named})


def test_list_needs_an_inbox_or_posted_by_me_and_not_both(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    assert "one of the arguments --inbox --posted-by-me is required" in _usage(capsys, "list")
    assert "not allowed with" in _usage(capsys, "list", "--inbox", INBOX, "--posted-by-me")
    both = ("--status", "todo", "--all")
    assert "not allowed with" in _usage(capsys, "list", "--inbox", INBOX, *both)
    assert "invalid choice" in _usage(capsys, "list", "--inbox", INBOX, "--status", "open")
    assert server.calls == []


def test_a_field_set_by_a_flag_and_a_token_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    for args, name in (
        (("--inbox", INBOX, "--limit", "5", "limit=6"), "limit"),
        (("--inbox", INBOX, "--status", "todo", "statuses=done"), "statuses"),
        (("--inbox", "a", "inbox=b"), "inbox"),
        (("--inbox", INBOX, "namespace=other"), "namespace"),
        (("--inbox", INBOX, "org=other"), "org"),
    ):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert err == f"loom tasks list: {name} is set by a flag and by a field; give it once\n"
    assert server.calls == []
    # With no --org the token names the org, as on `loom call`.
    assert cli.main(["tasks", "list", "--inbox", INBOX, "--namespace", "support", "org=acme"]) == 0
    capsys.readouterr()
    unfinished = {"inbox": INBOX, "statuses": UNFINISHED, "fields": COLUMNS}
    assert server.calls == [(LIST, {**SCOPE, **unfinished})]
    # --all only withholds the default: the statuses a token names are sent.
    code, _, _ = _run(capsys, "list", "--inbox", INBOX, "--all", "statuses=done")
    assert code == 0 and server.calls[-1][1]["statuses"] == ["done"]
    assert "has no field 'bogus'" in _usage(capsys, "list", "--inbox", INBOX, "bogus=1")
    # Only `list` takes tokens.
    for action in (("show", TID), ("dismiss", TID, "--reason", "No."), ("inboxes",)):
        assert "unrecognized arguments: bogus=1" in _usage(capsys, *action, "bogus=1")
    assert len(server.calls) == 2


def test_a_filter_the_op_ignores_beside_posted_by_me_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """With `posted_by_me` the operation lists the caller's posts and ignores the inbox,
    the poster and the owner, so a token cannot add one of them beside it."""
    server = _wired(monkeypatch, tmp_path, _Server())
    both = "inbox and posted_by_me are both set; give one"
    ignored = (
        "{0} filters the tasks of an inbox and posted_by_me ignores it; drop {0} or name an inbox"
    )
    for args, text in (
        (("--inbox", INBOX, "posted_by_me=true"), both),
        (("--inbox", INBOX, "posted_by_me:=true"), both),
        (("--posted-by-me", f"inbox={INBOX}"), both),
        (("--posted-by-me", "posted_by=alice"), ignored.format("posted_by")),
        (("--posted-by-me", "owner=reporter"), ignored.format("owner")),
    ):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert err == f"loom tasks list: {text}\n"
    assert server.calls == []
    # Beside an inbox the poster and the owner are filters the op reads.
    code, _, _ = _run(capsys, "list", "--inbox", INBOX, "posted_by=alice", "owner=reporter")
    sent = server.calls[-1][1]
    assert code == 0 and (sent["posted_by"], sent["owner"]) == ("alice", "reporter")
    # A token that leaves it off is sent as given: the inbox is still what is listed.
    code, _, _ = _run(capsys, "list", "--inbox", INBOX, "posted_by_me=false")
    sent = server.calls[-1][1]
    assert code == 0 and (sent["inbox"], sent["posted_by_me"]) == (INBOX, False)


def test_an_empty_listing_says_so_and_a_cut_one_says_more_match(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task(status="done")]))
    unfinished = "No unfinished task matches the filters; --all lists the finished ones too."
    code, out, err = _run(capsys, "list", "--inbox", INBOX)
    assert (code, out, err) == (0, f"{unfinished}\n", "")
    # The line names --all only when the command added the statuses itself.
    for flags in (("--status", "todo"), ("statuses=todo",)):
        code, out, _ = _run(capsys, "list", "--inbox", INBOX, *flags)
        assert (code, out) == (0, "No task matches the filters.\n")
    server.tasks.clear()
    code, out, _ = _run(capsys, "list", "--inbox", INBOX, "--all")
    assert (code, out) == (0, "No task matches the filters.\n")
    server.truncated = True
    code, out, _ = _run(capsys, "list", "--posted-by-me")
    assert code == 0 and out.split("\n") == [unfinished, MORE, ""]
    server.tasks[TID] = _task()
    code, out, _ = _run(capsys, "list", "--inbox", INBOX, "--limit", "1")
    assert code == 0 and out.split("\n")[1:] == [MORE, ""]


def test_list_json_asks_for_whole_tasks_and_prints_the_answer_unchanged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    held = _task(brief={"objective": "Compare the page with the contract."})
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, "list", "--inbox", INBOX, "--json")
    assert (code, err) == (0, "")
    # No column is named: the op serves whole tasks, under the same default statuses.
    assert server.calls == [(LIST, {**SCOPE, "inbox": INBOX, "statuses": UNFINISHED})]
    assert json.loads(out) == {"tasks": [held], "truncated": False}


def test_a_listed_row_without_a_column_prints_a_dash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a row a server a release behind serves without a column raises, or
    when a stored control character reaches the terminal."""
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    bare = {"task_id": "t-bare", "status": "blocked", "title": "Line\x1b[31m one\ntwo"}
    server.extra[LIST] = {"tasks": [bare]}
    code, out, _ = _run(capsys, "list", "--inbox", INBOX)
    assert code == 0
    assert _cells(out) == [["t-bare", "blocked", "-", "-", "-", "Line\\x1b[31m one\\ntwo"]]


def test_show_prints_the_task_with_its_brief_and_outcome(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    held = _task(
        status="in_progress",
        reason="Waiting for the contract",
        title="Check the refund\x1b[31m wording",
        priority=1,
        from_subject="human:ann",
        last_actor="agent:reporter",
        owner="reporter",
        fence=4,
        attempt=2,
        lease_until="2027-01-16 09:00:00",
        deadline="2027-01-20 00:00:00",
        not_before="2027-01-14 00:00:00",
        resume_at="2027-01-18 00:00:00",
        parent_task_id="t-parent",
        origin="run:run-9",
        created_at=EARLIER,
        brief={
            "objective": "Compare the page\nwith the contract.",
            "limits": {"b": 2, "a": ["é"]},
            "urgent": True,
        },
        outcome={"issue_url": "https://example.test/1"},
    )
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, "show", TID)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        TID,
        "  status        in_progress: Waiting for the contract",
        # A control character a poster stored is shown, never sent to the terminal.
        "  title         Check the refund\\x1b[31m wording",
        "  kind          review",
        f"  inbox         {INBOX}, owned by namespace support",
        "  priority      1",
        "  disclosure    internal",
        "  posted        2027-01-13T12:00:00 (2d ago) by human:ann",
        "  last change   2027-01-15T09:00:00 (3h ago) by agent:reporter",
        "  owner         reporter, lease until 2027-01-16T09:00:00, fence 4, attempt 2",
        "  due           2027-01-20T00:00:00",
        "  not before    2027-01-14T00:00:00",
        "  resumes       2027-01-18T00:00:00",
        "  parent        t-parent",
        "  origin        run:run-9",
        "  brief",
        "    objective: Compare the page",
        "      with the contract.",
        '    limits: {"a": ["é"], "b": 2}',
        "    urgent: true",
        "  outcome",
        "    issue_url: https://example.test/1",
        "",
    ]
    assert server.calls == [(GET, {**SCOPE, "task_id": TID})]
    code, out, err = _run(capsys, "show", TID, "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"found": True, "task": held}


def test_show_leaves_out_what_a_task_does_not_hold(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    blocked = _task(status="blocked", blocked_on="sender", reason="Which contract?")
    server = _wired(monkeypatch, tmp_path, _Server([blocked]))
    code, out, _ = _run(capsys, "show", TID)
    assert code == 0 and out.split("\n") == [
        TID,
        "  status        blocked on sender: Which contract?",
        f"  title         {TITLE}",
        "  kind          review",
        f"  inbox         {INBOX}, owned by namespace support",
        "  priority      2",
        "  disclosure    internal",
        # With no subject the poster is the agent that posted it.
        "  posted        2027-01-15T09:00:00 (3h ago) by planner",
        "  last change   2027-01-15T09:00:00 (3h ago)",
        "",
    ]
    # A task read from a server a release behind may lack a field: each is read with a
    # default.
    server.extra[GET] = {"task": {"task_id": TID, "status": "todo"}}
    code, out, _ = _run(capsys, "show", TID)
    assert code == 0 and out.split("\n")[:3] == [TID, "  status        todo", "  title         -"]


def test_show_prints_a_reminder_as_lines(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    should_act = {f"user{n:02d}@example.com": 1 for n in range(21)} | {"mia@example.com": 3}
    delete_at = int(datetime(2027, 1, 20, 4, tzinfo=UTC).timestamp())
    waiting = {"proposals_pending": 4, "proposals_oldest_days": 15, "reports_open": 1}
    waiting |= {"sources_withheld": 2, "sources_delete_at": delete_at}
    posted = memory_reminders.brief(
        "support",
        "2027-W02",
        by_state={"overdue": 3, "due": 2, "missing": 0},
        nobody_to_act=1,
        should_act=should_act,
        waiting=waiting,
        public_base_url="https://loom.example",
    )
    # A stored brief has its keys sorted.
    brief = json.loads(json.dumps(posted, sort_keys=True))
    _wired(monkeypatch, tmp_path, _Server([_reminder(brief=brief)]))
    code, out, err = _run(capsys, "show", TID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[1] == "  status        blocked on human"
    assert lines[lines.index("  last change   2027-01-15T09:00:00 (3h ago)") + 1 :] == [
        "  reminder      week 2027-W02, about support; counted when it was posted",
        f"    {posted['objective']}",
        "    due: 2",
        "    overdue: 3",
        "    nobody to act: 1",
        "    proposals oldest days: 15",
        "    proposals pending: 4",
        "    reports open: 1",
        "    sources with withheld copies: 2, first deletion due 2027-01-20 04:00 UTC",
        "    should act",
        "      mia@example.com  3 items",
        *(f"      user{n:02d}@example.com  1 item" for n in range(19)),
        "      and 2 more",
        "    https://loom.example/admin/review_queue?namespace=support&tab=stewardship",
        "",
    ]
    # The counts are the block: the brief is not printed a second time as keys.
    assert "  brief" not in lines and "accounts" not in out


def test_reminder_lines_read_a_missing_or_malformed_part_as_empty() -> None:
    label = "week -, about -; counted when it was posted"
    for nothing in ({}, None, [], "text"):
        assert cli_tasks.reminder_lines(nothing) == [label, "no count"]
    malformed = {
        "week": 7,
        "namespace": ["support"],
        "objective": {"text": "Waiting"},
        "stewardship": {"overdue": "3", "due": None, "nobody_to_act": "1"},
        "waiting": {"reports_open": [1], "sources_withheld": "2", "sources_delete_at": 5},
        "responsible": ["mia@example.com", {"account": 5, "items": 1}, {"items": 2}],
        "more_accounts": 4,
        "url": 9,
    }
    assert cli_tasks.reminder_lines(malformed) == [label, "no count"]
    parts = {"stewardship": [1], "waiting": "many", "responsible": {"account": "mia"}}
    assert cli_tasks.reminder_lines(parts) == [label, "no count"]
    # A time past a date's range prints no time, and a count without a time none either.
    for at in (1e30, -5, "soon", None):
        sources = {"waiting": {"sources_withheld": 2, "sources_delete_at": at}}
        assert cli_tasks.reminder_lines(sources) == [label, "sources with withheld copies: 2"]
    alone = {"waiting": {"sources_withheld": 1}}
    assert cli_tasks.reminder_lines(alone) == [label, "sources with withheld copies: 1"]
    # A time alone is no count, and an account's line needs no item count.
    named = {"waiting": {"sources_delete_at": 1800000000}, "responsible": [{"account": "mia"}]}
    assert cli_tasks.reminder_lines(named) == [label, "no count", "should act", "  mia  0 items"]
    escaped = cli_tasks.reminder_lines({"week": "W\x1b[31m", "objective": "One\ntwo"})
    assert escaped == [
        "week W\\x1b[31m, about -; counted when it was posted",
        "One\\ntwo",
        "no count",
    ]


def test_show_history_prints_one_line_an_event_and_json_adds_the_events(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    working = {"from_status": "in_progress", "to_status": "in_progress", "agent": "reporter"}
    events = [
        _event(1, "created", EARLIER, to_status="todo", actor="human:ann", agent="planner"),
        _event(2, "claimed", "2027-01-15 08:00:00", from_status="todo", to_status="in_progress")
        | {"agent": "reporter", "note": "Taking it."},
        _event(3, "heartbeat", "2027-01-15 08:30:00", **working),
        _event(4, "blocked", "2027-01-15 08:45:00", from_status="in_progress", to_status="blocked")
        | {"actor": "agent:reporter", "reason": "Needs the contract", "note": "Asked legal."},
        _event(5, "progress", AT),
    ]
    held = _task(status="blocked", blocked_on="human")
    server = _wired(monkeypatch, tmp_path, _Server([held], events))
    code, out, err = _run(capsys, "show", TID, "--history")
    assert (code, err) == (0, "")
    lines = out.split("\n")
    at = lines.index("  history")
    assert all(line.startswith("    ") for line in lines[at + 1 : -1])
    assert _cells("\n".join(lines[at + 1 :])) == [
        ["2027-01-13T12:00:00", "created", "todo", "human:ann"],
        ["2027-01-15T08:00:00", "claimed", "in_progress", "reporter", "Taking it."],
        ["2027-01-15T08:30:00", "heartbeat", "-", "reporter"],
        ["2027-01-15T08:45:00", "blocked", "blocked", "agent:reporter"]
        + ["Needs the contract; Asked legal."],
        ["2027-01-15T09:00:00", "progress", "-", "-"],
    ]
    asked = {**SCOPE, "task_id": TID}
    assert server.calls == [(GET, asked), (HISTORY, {**asked, "limit": 1000})]
    code, out, err = _run(capsys, "show", TID, "--history", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"found": True, "task": held, "events": events}
    server.calls.clear()
    code, out, _ = _run(capsys, "show", TID)
    assert code == 0 and "  history" not in out and server.ops() == [GET]
    server.events = []
    code, out, _ = _run(capsys, "show", TID, "--history")
    assert code == 0 and out.split("\n")[-3:] == ["  history", "    no event", ""]


def test_show_history_says_when_the_events_listed_are_the_ops_most(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    beats = [_event(n, "heartbeat", AT) for n in range(1, cli_tasks.HISTORY_LIMIT + 2)]
    server = _wired(monkeypatch, tmp_path, _Server([_task()], beats))
    cut = "loom tasks show: the first 1000 events are listed; the task may have more\n"
    code, out, err = _run(capsys, "show", TID, "--history")
    assert (code, err) == (0, cut)
    assert len(out.split("\n")[out.split("\n").index("  history") + 1 : -1]) == 1000
    # The answer has no field that says it was cut, so the line is printed with --json too.
    code, out, err = _run(capsys, "show", TID, "--history", "--json")
    assert (code, err) == (0, cut) and len(json.loads(out)["events"]) == 1000
    server.events = beats[:999]
    code, _, err = _run(capsys, "show", TID, "--history")
    assert (code, err) == (0, "")


def test_show_of_an_id_that_is_not_found_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    for flags in ((), ("--json",), ("--history",)):
        code, out, err = _run(capsys, "show", TID, *flags)
        assert (code, out) == (1, "")
        assert err == f"loom tasks show: {NOT_FOUND}\n"
    # One call each: no history is asked of a task the caller cannot read.
    assert server.ops() == [GET] * 3
    # An answer that holds no task object is read the same.
    server.extra[GET] = {"found": True}
    code, out, err = _run(capsys, "show", TID, "--history")
    assert (code, out, err) == (1, "", f"loom tasks show: {NOT_FOUND}\n")
    assert server.ops() == [GET] * 4


def test_accept_sends_the_priority_and_the_note_and_prints_the_new_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task(status="triage")]))
    code, out, err = _run(capsys, "accept", TID)
    assert (code, out, err) == (0, _state_line("todo"), "")
    # One call, sent at once, with nothing the person did not give.
    assert server.calls == [(ACCEPT, {**SCOPE, "task_id": TID})]
    code, out, _ = _run(capsys, "accept", TID, "--priority", "2", "--note", "ok")
    assert (code, out) == (0, _state_line("todo"))
    assert server.calls[-1] == (ACCEPT, {**SCOPE, "task_id": TID, "priority": 2, "note": "ok"})
    code, out, err = _run(capsys, "accept", TID, "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"task": server.tasks[TID], "seq": 7}
    assert "--priority" in _usage(capsys, "accept", TID, "--priority", "5")
    assert len(server.calls) == 3


def test_complete_claims_a_todo_task_then_completes_with_the_claims_fence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task(fence=3)]))
    outcome = {"issue_url": "https://example.test/1"}
    flags = ("--note", "Filed.", "--outcome", json.dumps(outcome))
    code, out, err = _run(capsys, "complete", TID, *flags)
    assert (code, err) == (0, "")
    assert out == _state_line("done", was=" (was todo)")
    asked = {**SCOPE, "task_id": TID}
    # The claim is the session agent's, for a day; the complete carries the fence the
    # claim answered, which the task read did not hold, and no agent of its own.
    assert server.calls == [
        (GET, asked),
        (CLAIM, {**asked, "lease_seconds": 86_400}),
        (COMPLETE, {**asked, "fence": 4, "agent": "-", "note": "Filed.", "outcome": outcome}),
    ]
    server.tasks[TID] = _task(fence=3)
    code, out, err = _run(capsys, "complete", TID, "--json")
    assert (code, err) == (0, "")
    # The complete's answer, not the read's or the claim's.
    assert json.loads(out) == {"task": server.tasks[TID], "seq": 7}
    assert server.tasks[TID]["status"] == "done"
    assert server.calls[-1] == (COMPLETE, {**asked, "fence": 4, "agent": "-"})


def test_complete_of_a_task_in_progress_sends_no_claim_and_the_fence_it_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    held = _task(status="in_progress", owner="reporter", fence=9)
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, "complete", TID)
    assert (code, err) == (0, "")
    # The line names the holder the task was taken from.
    assert out == _state_line("done", was=" (was in_progress, held by reporter)")
    asked = {**SCOPE, "task_id": TID}
    assert server.calls == [(GET, asked), (COMPLETE, {**asked, "fence": 9, "agent": "-"})]


def test_complete_is_not_sent_without_a_fence_read_or_answered(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an answer that holds no fence leads to a complete with a guessed one."""
    held = _task(status="in_progress", owner="reporter", fence=9)
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    server.extra[GET] = {"task": {k: v for k, v in held.items() if k != "fence"}}
    code, out, err = _run(capsys, "complete", TID)
    assert (code, out) == (1, "")
    assert err == "loom tasks: the task read holds no fence; nothing was completed\n"
    assert server.ops() == [GET]
    server.calls.clear()
    server.extra = {CLAIM: {"task": None}}
    server.tasks[TID] = _task()
    code, out, err = _run(capsys, "complete", TID)
    assert (code, out) == (1, "")
    assert err == (
        "loom tasks: the claim's answer holds no fence; run the command again to complete "
        "the task\n"
    )
    assert server.ops() == [GET, CLAIM]


def test_a_lost_fence_says_the_task_was_taken_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    taken = (
        "loom tasks complete: the task was taken by another claimant{who} before it could "
        "be completed; nothing was completed. Run "
        f'"loom tasks show {TID} --namespace support --org acme" to see who holds it.\n'
    )
    won = {"code": "TASK_ALREADY_CLAIMED", "message": "another claimant won the lease"}
    server.refusals[CLAIM] = (409, won)
    for flags in ((), ("--json",)):
        code, out, err = _run(capsys, "complete", TID, *flags)
        assert (code, out, err) == (1, "", taken.format(who=""))
    # A refused claim sends no complete.
    assert server.ops() == [GET, CLAIM] * 2
    server.calls.clear()
    del server.refusals[CLAIM]
    stale = {"code": "TASK_FENCE_STALE", "message": "the lease this fence belonged to is over"}
    server.refusals[COMPLETE] = (409, {**stale, "current_fence": 5, "owner": "reporter"})
    for flags in ((), ("--json",)):
        server.tasks[TID] = _task()
        code, out, err = _run(capsys, "complete", TID, *flags)
        assert (code, out, err) == (1, "", taken.format(who=" (reporter)"))
    # The complete is sent once: a lost fence is not sent again.
    assert server.ops() == [GET, CLAIM, COMPLETE] * 2
    # The owner is the server's text: a control character in it is shown escaped.
    server.refusals[COMPLETE] = (409, {**stale, "owner": "re\x1b[31mporter"})
    server.tasks[TID] = _task()
    code, _, err = _run(capsys, "complete", TID)
    assert code == 1 and "claimant (re\\x1b[31mporter) before" in err


def test_a_complete_that_fails_after_its_own_claim_says_to_run_it_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task(fence=3)]))
    # A refusal the transport never sends again.
    large = {"code": "VALIDATION_FAILED", "message": "the outcome is too large"}
    server.refusals[COMPLETE] = (422, large)
    refused = "loom tasks: [VALIDATION_FAILED] the outcome is too large"
    code, out, err = _run(capsys, "complete", TID)
    assert (code, out) == (1, "")
    assert err.splitlines() == [
        "loom tasks complete: this run claimed the task and the call that completes it "
        "failed; run the command again to complete it",
        refused,
    ]
    assert server.ops() == [GET, CLAIM, COMPLETE]
    # The task is now in progress under this run's claim: on a task read in progress
    # the same failure is the server's line alone.
    code, out, err = _run(capsys, "complete", TID)
    assert (code, out, err) == (1, "", f"{refused}\n")
    # The second run completes with the fence it reads.
    del server.refusals[COMPLETE]
    server.calls.clear()
    code, out, err = _run(capsys, "complete", TID)
    assert (code, err) == (0, "")
    assert out == _state_line("done", was=" (was in_progress, held by loom-cli)")
    asked = {**SCOPE, "task_id": TID}
    assert server.calls == [(GET, asked), (COMPLETE, {**asked, "fence": 4, "agent": "-"})]


def test_the_commands_a_refused_complete_names_carry_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `tasks show` a lost claim names, or the `tasks dismiss` a reminder's
    refusal names, leaves out the `--org` and `--server` the run was given: copied, it
    reads or dismisses a task of the default session's server and org. Fails too when a
    run given neither prints one."""
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    given = ("acme", "https://loom.example", None)
    won = {"code": "TASK_ALREADY_CLAIMED", "message": "another claimant won the lease"}
    server.refusals[CLAIM] = (409, won)
    _, _, err = _run(capsys, "complete", TID, tail=("--server", "https://loom.example"))
    show = err.split('"')[1]
    assert show == (
        f"loom tasks show {TID} --namespace support --org acme --server https://loom.example"
    )
    assert session_of(show) == given
    # A run given no session option.
    cli_tasks._taken(argparse.Namespace(task_id=TID, namespace="support"), LoomError("lost"))
    assert capsys.readouterr().err.split('"')[1] == f"loom tasks show {TID} --namespace support"

    server.tasks[TID] = _reminder()
    blocked = {"code": "TASK_NOT_CLAIMABLE", "message": "task is blocked; next: task.unblock"}
    server.refusals[CLAIM] = (409, blocked)
    _, _, err = _run(capsys, "complete", TID, tail=("--server", "https://loom.example"))
    dismiss = parsed(err.split('"')[1])
    assert (dismiss.action, dismiss.task_id, dismiss.reason) == ("dismiss", TID, "TEXT")
    assert (dismiss.org, dismiss.server, dismiss.profile) == given
    # A run given no session option.
    assert cli.main(["tasks", "complete", TID, "--namespace", "support"]) == 1
    assert capsys.readouterr().err.split('"')[1] == (
        f"loom tasks dismiss {TID} --namespace support --reason TEXT"
    )


def test_a_claim_the_server_refuses_sends_no_complete(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task(status="blocked", blocked_on="human")]))
    blocked = {"code": "TASK_NOT_CLAIMABLE", "message": "task is blocked; next: task.unblock"}
    server.refusals[CLAIM] = (409, blocked)
    refused = "loom tasks: [TASK_NOT_CLAIMABLE] task is blocked; next: task.unblock\n"
    code, out, err = _run(capsys, "complete", TID)
    # A blocked task of another kind: the server's refusal alone.
    assert (code, out, err) == (1, "", refused)
    server.tasks[TID] = _reminder()
    code, out, err = _run(capsys, "complete", TID)
    assert (code, out) == (1, "")
    # The server names task.unblock; a reminder is closed with dismiss.
    assert err == (
        "loom tasks complete: a weekly reminder is not completed; close it with "
        f'"loom tasks dismiss {TID} --namespace support --reason TEXT --org acme"\n{refused}'
    )
    later = {"code": "TASK_NOT_YET", "message": "task is scheduled for later"}
    server.refusals[CLAIM] = (409, later)
    for held in (_task(not_before="2027-02-01 00:00:00"), _reminder()):
        server.tasks[TID] = held
        code, out, err = _run(capsys, "complete", TID)
        assert (code, out) == (1, "")
        assert err == "loom tasks: [TASK_NOT_YET] task is scheduled for later\n"
    assert server.ops() == [GET, CLAIM] * 4


def test_an_outcome_is_a_json_object_read_before_any_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    outcome = {"issue_url": "https://example.test/1"}
    stored = tmp_path / "outcome.json"
    stored.write_text(json.dumps(outcome), encoding="utf-8")
    for given in (json.dumps(outcome), f"@{stored}"):
        server.tasks[TID] = _task()
        code, _, err = _run(capsys, "complete", TID, "--outcome", given)
        assert (code, err) == (0, "")
        assert server.calls[-1][1]["outcome"] == outcome
    sent = len(server.calls)
    code, out, err = _run(capsys, "complete", TID, "--outcome", "done")
    assert (code, out) == (2, "")
    assert err == f"loom tasks complete: outcome: not JSON: 'done'\n{OUTCOME_USAGE}"
    for not_an_object in ("[1]", '"done"', "null"):
        code, out, err = _run(capsys, "complete", TID, "--outcome", not_an_object)
        assert (code, out, err) == (2, "", OUTCOME_USAGE)
    code, out, err = _run(capsys, "complete", TID, "--outcome", f"@{tmp_path / 'absent.json'}")
    assert (code, out) == (2, "")
    assert err.startswith("loom tasks complete: outcome: cannot read ")
    assert err.endswith(f"\n{OUTCOME_USAGE}") and len(err.splitlines()) == 2
    assert len(server.calls) == sent


def test_complete_of_an_id_that_is_not_found_sends_no_write(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    for flags in ((), ("--json",)):
        code, out, err = _run(capsys, "complete", TID, *flags)
        assert (code, out, err) == (1, "", f"loom tasks complete: {NOT_FOUND}\n")
    assert server.ops() == [GET] * 2


def test_dismiss_sends_the_reason_with_no_claim_and_no_fence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_reminder()]))
    code, out, err = _run(capsys, "dismiss", TID, "--reason", "Read on Monday.")
    assert (code, err) == (0, "")
    assert out == f"wont_do: {TID} in {INBOX}  Weekly reminder for support\n"
    # One call: no read, no claim and no fence, so a blocked reminder is closed.
    assert server.calls == [(WONT_DO, {**SCOPE, "task_id": TID, "reason": "Read on Monday."})]
    server.tasks[TID] = _reminder()
    code, out, err = _run(capsys, "dismiss", TID, "--reason", "Read.", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"task": server.tasks[TID], "seq": 7}


def test_reassign_sends_the_inbox_and_the_reason_and_prints_both_tasks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    flags = ("--to", "billing", "--reason", "Billing owns refunds.")
    code, out, err = _run(capsys, "reassign", TID, *flags)
    assert (code, err) == (0, "")
    assert out == _state_line("cancelled") + _state_line("todo", MOVED, "billing")
    sent = {"task_id": TID, "to_inbox": "billing", "reason": "Billing owns refunds."}
    assert server.calls == [(REASSIGN, {**SCOPE, **sent})]
    server.tasks[TID] = _task()
    code, out, err = _run(capsys, "reassign", TID, *flags, "--json")
    assert (code, err) == (0, "")
    answer = json.loads(out)
    assert answer["task"]["status"] == "cancelled" and answer["replacement"]["task_id"] == MOVED


def test_dismiss_and_reassign_need_a_reason(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()]))
    assert "--reason" in _usage(capsys, "dismiss", TID)
    assert "--reason" in _usage(capsys, "reassign", TID, "--to", "billing")
    assert "--to" in _usage(capsys, "reassign", TID, "--reason", "Billing owns refunds.")
    assert "TASK_ID" in _usage(capsys, "dismiss", "--reason", "No.")
    assert server.calls == []


def test_inboxes_lists_the_namespaces_inboxes_and_everywhere(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    owned = [
        _inbox("escalations", description="Escalated answers.\nRead within a day."),
        _inbox(INBOX, owner_agent="reviewer-bot", description="Reviews of support answers."),
        _inbox("triage"),
    ]
    other = _inbox("billing", owner_namespace="finance", description="Refund\x1b[31m questions.")
    server = _wired(monkeypatch, tmp_path, _Server(inboxes=owned, elsewhere=[other]))
    code, out, err = _run(capsys, "inboxes")
    assert (code, err) == (0, "")
    assert _cells(out) == [
        # The first line of a description.
        ["escalations", "agent reviewer", "namespace support", "Escalated answers."],
        [INBOX, "agent reviewer-bot", "namespace support", "Reviews of support answers."],
        ["triage", "agent reviewer", "namespace support"],
    ]
    assert len({line.index("namespace support") for line in out.split("\n") if line}) == 1
    assert server.calls == [(INBOXES, SCOPE)]
    code, out, _ = _run(capsys, "inboxes", "--everywhere", "--limit", "500")
    assert code == 0
    assert _cells(out)[-1] == ["billing", "agent reviewer", "namespace finance"] + [
        "Refund\\x1b[31m questions."
    ]
    assert server.calls[-1] == (INBOXES, {**SCOPE, "mine_everywhere": True, "limit": 500})
    code, out, _ = _run(capsys, "inboxes", "--json")
    assert code == 0 and json.loads(out) == {"inboxes": owned}
    server.inboxes, server.elsewhere = [], []
    code, out, _ = _run(capsys, "inboxes")
    assert (code, out) == (
        0,
        "No inbox is owned by this namespace; --everywhere lists the ones you may post to.\n",
    )
    code, out, _ = _run(capsys, "inboxes", "--everywhere")
    assert (code, out) == (0, "No inbox is owned by this namespace or takes your posts.\n")


def test_a_refusal_prints_the_servers_code_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_reminder()]))
    own = {"code": "TASK_SELF_ACCEPT", "message": "a poster may not accept their own task"}
    server.refusals[ACCEPT] = (403, own)
    # A write on a task the caller cannot write is answered as for a missing task.
    server.refusals[WONT_DO] = (404, {"code": "RESOURCE_NOT_FOUND", "message": "no such task"})
    fixed = {"code": "VALIDATION_FAILED", "message": "a reminder is not moved to another inbox"}
    server.refusals[REASSIGN] = (422, fixed)
    reason = ("--reason", "No.")
    for argv, line in (
        (("accept", TID), "[TASK_SELF_ACCEPT] a poster may not accept their own task"),
        (("dismiss", TID, *reason), "[RESOURCE_NOT_FOUND] no such task"),
        (("reassign", TID, "--to", "billing", *reason), f"[VALIDATION_FAILED] {fixed['message']}"),
    ):
        for flags in ((), ("--json",)):
            code, out, err = _run(capsys, *argv, *flags)
            assert (code, out) == (1, "")
            assert err.splitlines()[0] == f"loom tasks: {line}"
            assert BEARER not in err
    assert server.ops() == [ACCEPT] * 2 + [WONT_DO] * 2 + [REASSIGN] * 2


def test_notes_go_to_standard_error_and_json_is_the_answer_unchanged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_task()], inboxes=[_inbox(INBOX)]))
    notes = {"ignored_args": ["newest_first"], "degraded": ["tasks: partial \x1b[31m"]}
    said = "not applied by the server: newest_first\ndegraded: tasks: partial \\x1b[31m\n"
    server.extra[LIST] = notes
    code, out, err = _run(capsys, "list", "--inbox", INBOX, "newest_first=true")
    assert (code, err) == (0, said) and _cells(out)[0][0] == TID
    code, out, err = _run(capsys, "list", "--inbox", INBOX, "newest_first=true", "--json")
    assert (code, err) == (0, "")
    assert {name: json.loads(out)[name] for name in notes} == notes
    reason = ("--reason", "No.")
    for op, argv in (
        (GET, ("show", TID)),
        (INBOXES, ("inboxes",)),
        (ACCEPT, ("accept", TID)),
        # The notes of the last answer read: the complete's, after a read and a claim.
        (COMPLETE, ("complete", TID)),
        (WONT_DO, ("dismiss", TID, *reason)),
        (REASSIGN, ("reassign", TID, "--to", "billing", *reason)),
    ):
        server.extra = {op: {"ignored_args": ["zzz"]}}
        server.tasks[TID] = _task()
        code, out, err = _run(capsys, *argv)
        assert code == 0 and out and err == "not applied by the server: zzz\n", op
        server.tasks[TID] = _task()
        code, out, err = _run(capsys, *argv, "--json")
        assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["zzz"], op
    # With --history: the notes of the task's answer, then the history's.
    server.extra = {GET: {"ignored_args": ["a"]}, HISTORY: {"degraded": ["events: partial"]}}
    code, out, err = _run(capsys, "show", TID, "--history")
    assert code == 0 and out
    assert err == "not applied by the server: a\ndegraded: events: partial\n"
    code, out, err = _run(capsys, "show", TID, "--history", "--json")
    assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["a"]
