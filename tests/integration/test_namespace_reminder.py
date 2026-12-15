"""A namespace's reminder inbox and the reserved reminder task, on a live server and
ClickHouse: the setting takes only an inbox the namespace owns and round-trips through
`namespace.get` and `namespace.list`; a reminder task seeded into `loom.tasks` is hidden
from a narrowed token, in a read and in the answer of a write, and from a token named as
the process; a user erasure deletes
every row version of each reminder that names the user and keeps the others; and a user
erasure run beside a namespace erasure leaves no reminder either of them owns, under one
lease.

The tests of the kind's rules seed their reminders straight into `loom.tasks`. The tests
of the weekly pass run the worker's pass in this process, as the supervisor would call
it, on the store the server under test writes to, each with its own `now`: one pass
posts one task for a namespace whose review ran out and the next posts none; no token
that may not read the namespace, and no narrowed one, reads the task; eight passes at
once, one of them cut before its created event, leave one reminder a
namespace, each with its created event; a post killed after its row gets its lease row
and its created event from the next pass; an earlier reminder left open beside the
week's is cancelled by the next pass; a pass cut between its cancel and its post is made
good by the next; and a user erasure that completes while posts wait leaves no row
naming the account. The next week's task counts a proposal that has waited 15 days, an
open report and a pending draft, and holds no word of them; and a pass over 500
namespaces ends inside the time a pass may start a turn in, within a bound of statements
a namespace. A source assigned to a worker subject whose copies are withheld is counted
with the time its copies are deleted at and alone posts the task; a verified one adds no
key; stamps that cannot be read skip the namespace for that pass; and a round over 2,000
namespaces reads each namespace's stamps once.

The pass's selection names no org, and a shared store holds other tests' namespaces.
`own_passes` reads the selection from the test's own org onward and drops every row
of another org before a turn starts, so a pass here takes no turn in a namespace the
test did not make: it posts to none, and none can fail the test.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.auth import revocation
from server.core import leases
from server.core.ch import get_client, query_tag
from server.core.datetimes import naive_utc_now
from server.core.errors import BackendUnavailableError
from server.erasure.store import steps_ledgers
from server.erasure.store.predicates import REMINDER_ACCOUNTS
from server.knowledge.app import copy_freshness
from server.knowledge.store import sources as sources_store
from server.memory.app import reminders as reminder_pass
from server.memory.domain import reminders as reminder_rules
from server.observability.budget_notifications import writer_lease_name
from server.tasks.app import reminders as reminder_tasks
from server.tasks.domain.reminders import REMINDER_AGENT, REMINDER_KIND, REMINDER_SUBJECT
from server.tasks.store import repo as task_repo
from server.workers import pass_context
from tests.integration._resources import past_rate_limit, unique_org
from tests.integration.test_worker_copy_withhold import _stamp_source

pytestmark = pytest.mark.usefixtures("ch_target_required")

ERIN = "erin@example.com"
OWNER = "owner@example.com"
# The `waiting` counts of a namespace with no proposal, report, draft, open mark or
# schema check.
NOTHING_ELSE = {
    "proposals_pending": 0,
    "proposals_oldest_days": 0,
    "reports_open": 0,
    "drafts_pending": 0,
    "stale_sections": 0,
    "stale_sections_oldest_days": 0,
    "document_drafts_pending": 0,
    "schema_checks_failing": 0,
}
_COLUMNS = [
    "org",
    "inbox",
    "namespace",
    "task_id",
    "kind",
    "status",
    "blocked_on",
    "title",
    "brief",
    "from_agent",
    "from_subject",
    "version",
]


def _seed(
    ch_client: Any, org: str, namespace: str, inbox: str, accounts: list[str], *, versions: int = 1
) -> str:
    """A reminder as Loom posts one, with `versions` row versions (the later ones
    cancelled, as a reader's dismissal writes them). Returns its id."""
    task_id = str(uuid.uuid4())
    brief = json.dumps({"objective": "Review what waits.", "accounts": accounts})
    for version in range(1, versions + 1):
        status = "blocked" if version == 1 else "cancelled"
        ch_client.insert(
            "loom.tasks",
            [
                [
                    org,
                    inbox,
                    namespace,
                    task_id,
                    REMINDER_KIND,
                    status,
                    "human",
                    f"What waits in {namespace}",
                    brief,
                    REMINDER_AGENT,
                    REMINDER_SUBJECT,
                    version,
                ]
            ],
            column_names=_COLUMNS,
        )
    return task_id


def _tasks(ch_client: Any, org: str, where: str = "1", **parameters: Any) -> set[tuple[str, str]]:
    """The (task id, namespace) of every row version of the org's tasks that matches
    `where`, read without FINAL: a version a merge has not folded away yet counts."""
    return set(
        ch_client.query(
            "SELECT DISTINCT toString(task_id), namespace FROM loom.tasks "
            f"WHERE org = {{org:String}} AND {where}",
            parameters={"org": org, **parameters},
        ).result_rows
    )


class _Api:
    """The server's ops for one org, as an org admin unless a call brings its own token."""

    def __init__(self, client: httpx.AsyncClient, org: str) -> None:
        self.client, self.org = client, org

    async def send(self, op: str, token: str = "", **body: Any) -> httpx.Response:
        headers = {"Authorization": f"Bearer {token}"} if token else None
        return await past_rate_limit(
            lambda: self.client.post(f"/v1/{op}", json={"org": self.org, **body}, headers=headers)
        )

    async def post(self, op: str, token: str = "", **body: Any) -> dict[str, Any]:
        response = await self.send(op, token, **body)
        assert response.status_code == 200, response.text
        answer: dict[str, Any] = response.json()
        return answer

    async def erase(self, scope_type: str, scope_value: str) -> dict[str, Any]:
        """The erasure, run again until it completes: a run that found the tasks' writer
        lease held answers `failed` and the next run resumes it."""
        last: dict[str, Any] = {}
        for _ in range(6):
            last = await self.post(
                "erasure.request",
                scope_type=scope_type,
                scope_value=scope_value,
                requester="test-suite",
            )
            if last["status"] == "completed":
                return last
        raise AssertionError(f"the {scope_type} erasure did not complete: {last}")


@pytest.fixture
async def api(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[_Api]:
    org = unique_org("reminder")
    token = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    async with httpx.AsyncClient(
        base_url=control_plane_url,
        headers={"Authorization": f"Bearer {token}"},
        timeout=120,
        trust_env=False,
    ) as client:
        yield _Api(client, org)


async def _two_namespaces(api: _Api) -> tuple[str, str, str, str]:
    """Two registered namespaces, each owning one inbox."""
    main, other = "reminder-main", "reminder-other"
    inbox, other_inbox = "main-reviews", "other-reviews"
    for namespace, name in ((main, inbox), (other, other_inbox)):
        await api.post("namespace.register", namespace=namespace, owner_email=OWNER)
        await api.post("inbox.register", namespace=namespace, inbox=name, owner_agent="reviewer")
    return main, other, inbox, other_inbox


async def test_the_setting_round_trips_and_a_user_erasure_reaches_a_seeded_reminder(
    api: _Api, ch_client: Any, mint_test_token: Any
) -> None:
    org = api.org
    main, other, inbox, other_inbox = await _two_namespaces(api)

    async def stored() -> tuple[str, str]:
        got = await api.post("namespace.get", namespace=main)
        listing = await api.post("namespace.list")
        (listed,) = [row for row in listing["rows"] if row["namespace"] == main]
        return got["reminder_inbox"], listed["reminder_inbox"]

    assert await stored() == ("", "")
    # An inbox another namespace owns, and a name that is no inbox, are refused alike.
    for foreign in (other_inbox, "no-such-inbox"):
        refused = await api.send(
            "namespace.register", namespace=main, owner_email=OWNER, reminder_inbox=foreign
        )
        assert refused.status_code == 422, refused.text
        assert refused.json()["detail"]["code"] == "VALIDATION_FAILED"
        assert "reminder_inbox must name an existing task inbox owned by this namespace" in (
            refused.text
        )
    assert await stored() == ("", "")
    await api.post("namespace.register", namespace=main, owner_email=OWNER, reminder_inbox=inbox)
    assert await stored() == (inbox, inbox)
    # A settings write that omits the field keeps the inbox; the empty name clears it.
    await api.post("namespace.register", namespace=main, owner_email=OWNER, description="x")
    assert await stored() == (inbox, inbox)
    await api.post("namespace.register", namespace=main, owner_email=OWNER, reminder_inbox="")
    assert await stored() == ("", "")

    # The kind is Loom's: no caller posts one.
    posted = await api.send(
        "task.create", namespace=main, inbox=inbox, kind=REMINDER_KIND, title="mine"
    )
    assert posted.status_code == 422, posted.text
    assert "reserved for the reminder Loom posts" in posted.text

    names_erin = _seed(ch_client, org, main, inbox, ["alice@example.com", ERIN], versions=2)
    names_others = _seed(ch_client, org, main, inbox, ["alice@example.com"])
    ordinary = (
        await api.post("task.create", namespace=main, inbox=inbox, kind="review", title="read me")
    )["task"]["task_id"]

    async def reads(token: str = "") -> tuple[bool, bool, set[str]]:
        got = await api.post("task.get", token, namespace=main, task_id=names_erin)
        history = await api.post("task.history", token, namespace=main, task_id=names_erin)
        listed = await api.post("task.list", token, namespace=main, inbox=inbox)
        return got["found"], history["found"], {t["task_id"] for t in listed["tasks"]}

    # A reader of the whole namespace reads the reminder with the inbox's other tasks.
    assert await reads() == (True, True, {names_erin, names_others, ordinary})
    # A token narrowed to one user reads no reminder, and the ordinary task as before.
    narrowed = mint_test_token(
        org=org, namespaces=[main], roles=["writer"], read_scope="own_user", read_user_id="u1"
    )
    assert await reads(narrowed) == (False, False, {ordinary})
    # A token named as the process, with no role on the namespace, is not its poster.
    spelled = mint_test_token(org=org, namespaces=[other], subject=REMINDER_SUBJECT)
    got = await api.post("task.get", spelled, namespace=other, task_id=names_erin)
    assert (got["found"], got["task"]) == (False, None)
    mine = await api.post("task.list", spelled, namespace=other, posted_by_me=True)
    assert mine["tasks"] == []
    cancelled = await api.send(
        "task.cancel", spelled, namespace=other, task_id=names_erin, reason="mine"
    )
    assert cancelled.status_code == 404, cancelled.text
    # Its subject has no poster cursor, which would hold every reminder's events.
    cursor = await api.send("task.updates", spelled, namespace=other)
    assert cursor.status_code == 422 and "has no poster cursor" in cursor.text, cursor.text
    stream = await api.client.get(
        "/v1/task/watch",
        params={"org": org, "posted_by_me": 1},
        headers={"Authorization": f"Bearer {spelled}"},
    )
    assert stream.status_code == 422 and "has no poster cursor" in stream.text, stream.text
    # Neither an edit nor a move is taken, from the owner side either.
    edited = await api.send(
        "task.update", namespace=main, task_id=names_others, if_match_version=1, title="x"
    )
    assert edited.status_code == 422 and "a reminder is not edited" in edited.text, edited.text
    await api.post("inbox.register", namespace=main, inbox="main-second", owner_agent="reviewer")
    moved = await api.send(
        "task.reassign", namespace=main, task_id=names_others, to_inbox="main-second", reason="x"
    )
    assert moved.status_code == 422 and "not moved to another inbox" in moved.text, moved.text

    # The narrowed token holds writer on the namespace, and a write serves it no reminder
    # either: one that names the task answers as for a missing task, and a pull leases
    # none, while the same pull by a reader of the whole namespace leases it.
    for op, more in (
        ("task.cancel", {"reason": "seen"}),
        ("task.wont_do", {"reason": "seen"}),
        ("task.unblock", {}),
        ("task.claim", {}),
    ):
        hidden = await api.send(op, narrowed, namespace=main, task_id=names_others, **more)
        assert hidden.status_code == 404, (op, hidden.text)
    # A reopen gives the seeded task the lease row a claim takes, and leaves it `todo`.
    for op in ("task.wont_do", "task.reopen"):
        await api.post(op, namespace=main, task_id=names_others, reason="again")
    pulled = await api.post("task.pull", narrowed, namespace=main, inbox=inbox, limit=5)
    assert REMINDER_KIND not in {t["kind"] for t in pulled["tasks"]}, pulled
    pulled = await api.post("task.pull", namespace=main, inbox=inbox, limit=5)
    assert names_others in {t["task_id"] for t in pulled["tasks"]}, pulled

    reminders = "kind = {kind:String}"
    assert _tasks(ch_client, org, reminders, kind=REMINDER_KIND) == {
        (names_erin, main),
        (names_others, main),
    }
    # The user is erased under a spelling with upper-case letters.
    erased = await api.erase("user_id", "Erin@Example.com")
    assert erased["residue_count"] == 0, erased
    step = {s["step"]: s["rows_affected"] for s in erased["steps"]}
    # Both versions, or the one a merge has folded them into.
    assert step["tasks.person_delete"] in (1, 2), erased["steps"]
    # No row version of the reminder that names the user is left; the others are.
    assert _tasks(ch_client, org, "task_id = {id:UUID}", id=names_erin) == set()
    assert _tasks(ch_client, org, REMINDER_ACCOUNTS, spellings=[ERIN]) == set()
    assert _tasks(ch_client, org, reminders, kind=REMINDER_KIND) == {(names_others, main)}
    assert (await reads())[2] == {names_others, ordinary}


@pytest.fixture
async def server_ch() -> AsyncIterator[Any]:
    """The server's own ClickHouse client in this process, for a step called directly."""
    from server.core.ch import get_client, set_query_tag

    client = get_client()
    await client.connect()
    set_query_tag("test.namespace_reminder")
    yield client
    await client.disconnect()


async def test_a_user_erasure_beside_a_namespace_erasure_leaves_no_reminder(
    api: _Api, ch_client: Any, server_ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """40 reminders across two inboxes, a user erasure and a namespace erasure started
    together. Fails when a row version names the user, a row of the erased namespace is
    left, or the two steps do not share the lease."""
    org = api.org
    main, other, inbox, other_inbox = await _two_namespaces(api)
    kept: list[str] = []
    for i in range(20):
        # Half name the user, in each namespace; every second one has a later version.
        accounts = ["alice@example.com", ERIN] if i % 2 else [f"reviewer-{i}@example.com"]
        _seed(ch_client, org, main, inbox, accounts, versions=1 + i % 2)
        task_id = _seed(ch_client, org, other, other_inbox, accounts, versions=1 + (i + 1) % 2)
        if ERIN not in accounts:
            kept.append(task_id)
    seeded = _tasks(ch_client, org)
    assert len(seeded) == 40

    # One lease: while another writer holds it, neither step deletes. The steps wait 30
    # seconds for the lease on a server; here each waits a moment.
    holding = leases.holding

    def brief_wait(name: str, **options: Any) -> Any:
        return holding(name, **{**options, "wait_s": 0.2})

    async with leases.holding(writer_lease_name(org), ttl_s=120, wait_s=5) as held:
        assert held
        monkeypatch.setattr(steps_ledgers.leases, "holding", brief_wait)
        with pytest.raises(BackendUnavailableError):
            await steps_ledgers.delete_person_tasks_by_user(org, [ERIN])
        with pytest.raises(BackendUnavailableError):
            await steps_ledgers.delete_tasks_by_namespace(org, main)
        monkeypatch.undo()
    assert _tasks(ch_client, org) == seeded

    user, namespace = await asyncio.gather(api.erase("user_id", ERIN), api.erase("namespace", main))
    assert (user["residue_count"], namespace["residue_count"]) == (0, 0), (user, namespace)

    assert _tasks(ch_client, org, REMINDER_ACCOUNTS, spellings=[ERIN]) == set()
    assert _tasks(ch_client, org, "namespace = {ns:String}", ns=main) == set()
    assert _tasks(ch_client, org) == {(task_id, other) for task_id in kept} and len(kept) == 10


# ---------------------------------------------------------------- the weekly pass

Pass = Callable[[datetime], Awaitable[dict[str, int]]]
_ASSIGN_COLUMNS = [
    "org",
    "namespace",
    "target_kind",
    "target_key",
    "agent",
    "at",
    "event",
    "steward",
    "review_every_days",
    "actor",
]


@pytest.fixture
async def own_passes(api: _Api, server_ch: Any, monkeypatch: pytest.MonkeyPatch) -> Pass:
    """The worker's pass, run in this process over the test's own org."""
    return await passes_of(api.org, monkeypatch)


async def passes_of(org: str, monkeypatch: pytest.MonkeyPatch) -> Pass:
    """The worker's pass, run in this process over `org` alone, on the server's
    ClickHouse client the caller connected. The selection statement runs as the worker
    runs it, from the org's first namespace onward, and a row of another org is dropped
    before its turn. The revocation list is read as a server reads it at start: an
    unloaded one holds every pass."""
    await revocation.refresh()
    selection = reminder_pass.store.named_inboxes

    async def own_org(after: tuple[str, str], limit: int) -> list[tuple[str, str, str]]:
        rows = await selection(max(after, (org, "")), limit)
        return [row for row in rows if row[0] == org]

    monkeypatch.setattr(reminder_pass.store, "named_inboxes", own_org)

    async def run(now: datetime) -> dict[str, int]:
        pass_context.begin(reminder_pass.WORKER)
        try:
            return await reminder_pass.run(now)
        finally:
            pass_context.clear()

    return run


async def _reminded(api: _Api, namespace: str) -> str:
    """A registered namespace that owns an inbox and names it for its reminders."""
    inbox = f"{namespace}-reviews"
    await api.post("namespace.register", namespace=namespace, owner_email=OWNER)
    await api.post("inbox.register", namespace=namespace, inbox=inbox, owner_agent="reviewer")
    await api.post(
        "namespace.register", namespace=namespace, owner_email=OWNER, reminder_inbox=inbox
    )
    return inbox


def _put_under_stewardship(
    ch_client: Any, org: str, namespaces: list[str], steward: str = ""
) -> None:
    """One item under stewardship in each namespace, written as `stewardship.assign`
    writes it. The key names no live memory, so the item reads `missing` and waits."""
    at = naive_utc_now() - timedelta(days=1)
    ch_client.insert(
        "loom.stewardship_events",
        [
            [org, ns, "memory", "glossary/sla", "-", at, "assign", steward, 30, f"human:{OWNER}"]
            for ns in namespaces
        ],
        column_names=_ASSIGN_COLUMNS,
    )


def _reminders(ch_client: Any, org: str) -> dict[str, set[str]]:
    """The ids of the org's reminder tasks by namespace, read without FINAL."""
    found: dict[str, set[str]] = {}
    for task_id, namespace in _tasks(ch_client, org, "kind = {kind:String}", kind=REMINDER_KIND):
        found.setdefault(namespace, set()).add(task_id)
    return found


def _naming(ch_client: Any, org: str, account: str) -> set[tuple[str, str]]:
    """Every row version of the org's tasks whose brief holds `account` in any case."""
    return _tasks(
        ch_client, org, "positionCaseInsensitive(brief, {account:String}) > 0", account=account
    )


async def test_a_review_40_days_old_posts_one_task_and_the_next_pass_none(
    api: _Api, ch_client: Any, mint_test_token: Any, own_passes: Pass
) -> None:
    """Fails when the pass posts nothing for an overdue review, posts again in the same
    week, leaves the steward out of the brief, shows the task to a token that may not
    read the namespace or to a narrowed one, or leaves it after the namespace's erasure."""
    org, main, other = api.org, "reminder-main", "reminder-other"
    inbox = await _reminded(api, main)
    await api.post("namespace.register", namespace=other, owner_email=OWNER)
    key = "glossary/sla"
    await api.post(
        "memory.set",
        namespace=main,
        agent="-",
        memory_key=key,
        value=f"The SLA for premium support is four hours, note {uuid.uuid4().hex}.",
    )
    await api.post("grants.create", namespace=main, subject=ERIN, role="writer")
    await api.post(
        "stewardship.assign",
        namespace=main,
        target_kind="memory",
        target_key=key,
        agent="-",
        steward=ERIN,
        review_every_days=30,
    )
    read = await api.post("memory.get", namespace=main, agent="-", memory_key=key)
    now = naive_utc_now()
    ch_client.insert(
        "loom.stewardship_events",
        [
            [
                org,
                main,
                "memory",
                key,
                "-",
                now - timedelta(days=40),
                "review",
                "confirmed",
                read["content_sha256"],
                f"human:{ERIN}",
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "target_kind",
            "target_key",
            "agent",
            "at",
            "event",
            "result",
            "sha256",
            "actor",
        ],
    )
    counts = (await api.post("stewardship.list", namespace=main))["counts"]
    assert counts == {
        "total": 1,
        "by_state": {"overdue": 1},
        "by_problem": {},
        "nobody_to_act": 0,
    }

    assert await own_passes(now) == {
        "namespaces": 1,
        "posted": 1,
        "cancelled": 0,
        "skipped": 0,
        "busy": 0,
        "failed": 0,
    }
    listed = await api.post("task.list", namespace=main, inbox=inbox, kinds=[REMINDER_KIND])
    (task,) = listed["tasks"]
    week = reminder_rules.week_key(now)
    assert task["brief"] == {
        "objective": f"Waiting in {main}: 1 overdue.",
        "namespace": main,
        "week": week,
        "stewardship": {
            "missing": 0,
            "never_reviewed": 0,
            "out_of_date": 0,
            "correction_requested": 0,
            "needs_evidence": 0,
            "overdue": 1,
            "due": 0,
            "nobody_to_act": 0,
        },
        "responsible": [{"account": ERIN, "items": 1}],
        "accounts": [ERIN],
        "more_accounts": 0,
        "waiting": NOTHING_ELSE,
        "url": task["brief"]["url"],
    }
    assert task["brief"]["url"].endswith(f"/admin/review_queue?namespace={main}&tab=stewardship")
    kept = {
        "kind": REMINDER_KIND,
        "status": "blocked",
        "blocked_on": "human",
        "namespace": main,
        "inbox": inbox,
        "title": f"Weekly reminder for {main}",
        "from_subject": REMINDER_SUBJECT,
        "from_agent": REMINDER_AGENT,
        "priority": 3,
        "disclosure": "internal",
        "owner": "",
        "fence": 0,
    }
    assert {name: task[name] for name in kept} == kept
    task_id = task["task_id"]
    history = await api.post("task.history", namespace=main, task_id=task_id)
    (created,) = history["events"]
    assert (created["event"], created["to_status"], created["actor"], created["agent"]) == (
        "created",
        "blocked",
        REMINDER_SUBJECT,
        REMINDER_AGENT,
    )
    assert created["patch"] == {"kind": REMINDER_KIND, "blocked_on": "human"}
    stored = ch_client.query(
        "SELECT source_class FROM loom.task_events WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    assert stored == [("derived",)]
    keys = ch_client.query(
        "SELECT idempotency_key FROM loom.tasks FINAL WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    assert keys == [(reminder_rules.idempotency_key(main, week),)]
    # The brief lists the account in the form the user erasure's predicate matches.
    assert _tasks(ch_client, org, REMINDER_ACCOUNTS, spellings=[ERIN]) == {(task_id, main)}

    # The next pass of the week posts none.
    for later in (now, now + timedelta(minutes=5)):
        assert (await own_passes(later))["posted"] == 0
    assert _reminders(ch_client, org) == {main: {task_id}}

    # No pull returns it: it is blocked on a human.
    pulled = await api.post("task.pull", namespace=main, inbox=inbox, limit=5)
    assert pulled["tasks"] == []
    # A writer narrowed to one user reads no reminder, by any read of the inbox: the
    # events it is served hold a kind and statuses, and no account.
    narrowed = mint_test_token(
        org=org, namespaces=[main], roles=["writer"], read_scope="own_user", read_user_id="u1"
    )
    got = await api.post("task.get", narrowed, namespace=main, task_id=task_id)
    assert (got["found"], got["task"]) == (False, None)
    assert (await api.post("task.list", narrowed, namespace=main, inbox=inbox))["tasks"] == []
    assert (await api.post("task.pull", narrowed, namespace=main, inbox=inbox))["tasks"] == []
    # The long poll returns once the event is older than the cursor's lag.
    updates = await api.send("task.updates", narrowed, namespace=main, inbox=inbox, wait_seconds=20)
    assert updates.status_code == 200 and ERIN not in updates.text, updates.text
    assert [e["event"] for e in updates.json()["events"]] == ["created"]
    stream = await api.client.get(
        "/v1/task/watch",
        params={"org": org, "inbox": inbox, "max_seconds": 1},
        headers={"Authorization": f"Bearer {narrowed}"},
    )
    assert stream.status_code == 200 and ERIN not in stream.text, stream.text
    assert task_id in stream.text and "objective" not in stream.text
    # A reader of another namespace of the org, and a token of another org, read nothing.
    for stranger in (
        mint_test_token(org=org, namespaces=[other], roles=["viewer"], subject="reader"),
        mint_test_token(org=unique_org("reminder-far"), namespaces=["*"], roles=["admin"]),
    ):
        far = await api.send("task.get", stranger, namespace=other, task_id=task_id)
        assert far.status_code in (200, 403), far.text
        assert far.status_code == 403 or far.json()["found"] is False, far.text
        assert ERIN not in far.text
        listing = await api.send("task.list", stranger, namespace=other, inbox=inbox)
        assert listing.status_code in (403, 404), listing.text
        assert ERIN not in listing.text

    # Erasing the namespace removes the task.
    erased = await api.erase("namespace", main)
    assert erased["residue_count"] == 0, erased
    assert _reminders(ch_client, org) == {}


async def test_eight_concurrent_passes_post_one_task_a_namespace(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Eight passes at once over 20 namespaces, one of them cut before its created
    event, then one more pass. Fails when the create is not idempotent across
    passes: a namespace would hold a second reminder of the week. Fails when the cut
    post leaves its row: the week's key would stop the next post, and the reminder
    would keep no created event."""
    org = api.org
    names = [f"crowd-{i:02d}" for i in range(20)]
    for at in range(0, len(names), 5):
        await asyncio.gather(*(_reminded(api, name) for name in names[at : at + 5]))
    _put_under_stewardship(ch_client, org, names)
    now = naive_utc_now()

    # The first pass to store a task row is cut before its created event, as a
    # cancelled pass is: the post takes its row back, and a later one posts it whole.
    log_transition = reminder_tasks._log_transition
    cut: list[str] = []

    async def cut_once(task: Any, row: Any, seq: int, **fields: Any) -> None:
        if not cut and fields["event"] == "created":
            cut.append(str(row["task_id"]))
            raise asyncio.CancelledError
        await log_transition(task, row, seq, **fields)

    monkeypatch.setattr(reminder_tasks, "_log_transition", cut_once)
    ended = await asyncio.gather(*(own_passes(now) for _ in range(8)), return_exceptions=True)
    cancelled = [e for e in ended if isinstance(e, asyncio.CancelledError)]
    done = [e for e in ended if isinstance(e, dict)]
    assert (len(cancelled), len(done)) == (1, 7), ended
    assert sum(d["failed"] for d in done) == 0, done
    # Whatever the eight left undone, one more pass finishes.
    last = await own_passes(now)
    assert (last["failed"], last["busy"]) == (0, 0), last

    found = _reminders(ch_client, org)
    assert sorted(found) == names
    assert [len(ids) for ids in found.values()] == [1] * 20, found
    assert sum(d["posted"] for d in done) + last["posted"] == 20
    week = reminder_rules.week_key(now)
    keys = ch_client.query(
        "SELECT namespace, idempotency_key, status FROM loom.tasks FINAL "
        "WHERE org = {org:String} ORDER BY namespace",
        parameters={"org": org},
    ).result_rows
    assert keys == [(n, reminder_rules.idempotency_key(n, week), "blocked") for n in names]
    # Each of the 20 tasks has its one created event and the cut row is gone; a further
    # pass posts none.
    events = ch_client.query(
        "SELECT toString(task_id), count() FROM loom.task_events "
        "WHERE org = {org:String} AND event = 'created' GROUP BY task_id",
        parameters={"org": org},
    ).result_rows
    posted = {task_id for ids in found.values() for task_id in ids}
    assert dict(events) == dict.fromkeys(posted, 1) and len(posted) == 20
    assert len(cut) == 1 and cut[0] not in posted
    assert (await own_passes(now))["posted"] == 0
    assert _reminders(ch_client, org) == found


def _lease_rows(ch_client: Any, task_id: str) -> list[tuple[str, int]]:
    """The owner and fence of each lease row of the task."""
    return list(
        ch_client.query(
            "SELECT owner, fence FROM loom.task_leases WHERE task_id = {id:String}",
            parameters={"id": task_id},
        ).result_rows
    )


@pytest.mark.parametrize("killed_at", ["its lease row", "its created event"])
async def test_a_post_killed_after_its_row_is_finished_next_time(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch, killed_at: str
) -> None:
    """Fails when the week's reminder of a post a killed process cut after its row
    keeps no created event or no lease row: the week's key stops a second post, so the
    inbox's webhook and the task's history would never show the reminder, and no agent
    could claim it once a person unblocks it."""
    org, name = api.org, "reminder-killed"
    await _reminded(api, name)
    _put_under_stewardship(ch_client, org, [name])
    now = naive_utc_now()

    async def killed(*args: Any, **fields: Any) -> None:
        raise asyncio.CancelledError

    async def nothing(*args: Any, **fields: Any) -> None:
        return None

    # A killed process makes no later write and takes nothing back.
    with monkeypatch.context() as dead:
        if killed_at == "its lease row":
            dead.setattr(task_repo.KeeperLeases, "ensure_row", killed)
        else:
            dead.setattr(reminder_tasks, "_log_transition", killed)
        dead.setattr(reminder_tasks.store, "remove_posted", nothing)
        dead.setattr(reminder_tasks, "_drop_lease", nothing)
        with pytest.raises(asyncio.CancelledError):
            await own_passes(now)
    ((task_id,),) = _reminders(ch_client, org).values()
    assert (await api.post("task.history", namespace=name, task_id=task_id))["events"] == []
    # The lease row is written before the created event.
    left = [] if killed_at == "its lease row" else [("", 0)]
    assert _lease_rows(ch_client, task_id) == left

    # The next pass finishes the post and posts no second task; the one after writes
    # nothing.
    for _ in range(2):
        assert (await own_passes(now))["posted"] == 0
    assert _lease_rows(ch_client, task_id) == [("", 0)]
    history = await api.post("task.history", namespace=name, task_id=task_id)
    (created,) = history["events"]
    assert (created["event"], created["to_status"], created["actor"], created["agent"]) == (
        "created",
        "blocked",
        REMINDER_SUBJECT,
        REMINDER_AGENT,
    )
    assert created["patch"] == {"kind": REMINDER_KIND, "blocked_on": "human", "backfilled": True}
    stored = ch_client.query(
        "SELECT event, source_class FROM loom.task_events WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    assert stored == [("created", "derived")]
    assert _reminders(ch_client, org) == {name: {task_id}}
    # A person unblocks the reminder and an agent claims it at once: the claim is
    # decided on the lease row.
    await api.post("task.unblock", namespace=name, task_id=task_id)
    claimed = await api.post("task.claim", namespace=name, agent="reviewer", task_id=task_id)
    assert (claimed["task"]["status"], claimed["task"]["owner"]) == ("in_progress", "reviewer")
    assert _lease_rows(ch_client, task_id) == [("reviewer", 1)]


async def test_an_earlier_reminder_left_open_is_cancelled_by_the_next_pass(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an earlier reminder whose cancel wrote nothing, as one that finds the
    task writer busy does, stays open beside the week's task: the next pass cancels it
    and leaves the week's task."""
    org, name = api.org, "reminder-both"
    await _reminded(api, name)
    _put_under_stewardship(ch_client, org, [name])
    now = naive_utc_now()
    assert (await own_passes(now - timedelta(days=7)))["posted"] == 1

    async def busy(*args: Any, **fields: Any) -> bool:
        return False

    with monkeypatch.context() as held:
        held.setattr(reminder_tasks, "cancel_reminder", busy)
        first = await own_passes(now)
    assert (first["posted"], first["cancelled"]) == (1, 0), first

    def stored() -> dict[str, tuple[str, str]]:
        rows = ch_client.query(
            "SELECT idempotency_key, status, reason FROM loom.tasks FINAL WHERE org = {org:String}",
            parameters={"org": org},
        ).result_rows
        return {key: (status, reason) for key, status, reason in rows}

    earlier, week = (
        reminder_rules.idempotency_key(name, reminder_rules.week_key(at))
        for at in (now - timedelta(days=7), now)
    )
    assert stored() == {earlier: ("blocked", ""), week: ("blocked", "")}
    second = await own_passes(now)
    assert (second["posted"], second["cancelled"]) == (0, 1), second
    assert stored() == {earlier: ("cancelled", "superseded"), week: ("blocked", "")}
    third = await own_passes(now)
    assert (third["posted"], third["cancelled"]) == (0, 0), third


async def test_a_pass_killed_between_the_cancel_and_the_post_posts_one_next_time(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass that cancelled last week's reminder and died before its post
    leaves the namespace without a reminder: the next pass finds none open and none of
    this week, and posts."""
    org, name = api.org, "reminder-cut"
    await _reminded(api, name)
    _put_under_stewardship(ch_client, org, [name])
    now = naive_utc_now()
    assert (await own_passes(now - timedelta(days=7)))["posted"] == 1
    ((earlier,),) = _reminders(ch_client, org).values()

    post_weekly = reminder_tasks.post_weekly

    async def killed(*args: Any, **fields: Any) -> bool:
        raise asyncio.CancelledError

    monkeypatch.setattr(reminder_tasks, "post_weekly", killed)
    with pytest.raises(asyncio.CancelledError):
        await own_passes(now)
    statuses = ch_client.query(
        "SELECT toString(task_id), status, reason FROM loom.tasks FINAL WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    assert statuses == [(earlier, "cancelled", "superseded")]

    monkeypatch.setattr(reminder_tasks, "post_weekly", post_weekly)
    assert (await own_passes(now))["posted"] == 1
    assert (await own_passes(now))["posted"] == 0
    rows = ch_client.query(
        "SELECT idempotency_key, status FROM loom.tasks FINAL WHERE org = {org:String} "
        "ORDER BY idempotency_key",
        parameters={"org": org},
    ).result_rows
    weeks = sorted(reminder_rules.week_key(at) for at in (now - timedelta(days=7), now))
    by_week = dict(rows)
    assert len(rows) == 2 and set(by_week.values()) == {"cancelled", "blocked"}
    assert sorted(by_week) == [reminder_rules.idempotency_key(name, week) for week in weeks]
    assert by_week[reminder_rules.idempotency_key(name, reminder_rules.week_key(now))] == "blocked"


async def test_a_user_erasure_during_eight_passes_leaves_no_account(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Eight passes over twelve namespaces whose steward is one account. The first post
    lands; every other one has derived its brief, which names the account, and waits
    while the account's erasure runs to its end. Fails when a post is not fenced and
    checked against the erasure: a row naming the account would land behind it."""
    org = api.org
    names = [f"erase-{i:02d}" for i in range(12)]
    for at in range(0, len(names), 4):
        await asyncio.gather(*(_reminded(api, name) for name in names[at : at + 4]))
    for name in names:
        await api.post("grants.create", namespace=name, subject=ERIN, role="writer")
    _put_under_stewardship(ch_client, org, names, steward=ERIN)
    now = naive_utc_now()

    post_weekly = reminder_tasks.post_weekly
    landed, held, erased = asyncio.Event(), asyncio.Event(), asyncio.Event()
    briefs: list[dict[str, Any]] = []

    async def gated(*args: Any, **fields: Any) -> bool:
        first = not briefs
        briefs.append(fields["brief"])
        if not first:
            held.set()
            await erased.wait()
        try:
            return await post_weekly(*args, **fields)
        finally:
            if first:
                landed.set()

    monkeypatch.setattr(reminder_tasks, "post_weekly", gated)
    passes = [asyncio.ensure_future(own_passes(now)) for _ in range(8)]
    await asyncio.wait_for(asyncio.gather(landed.wait(), held.wait()), timeout=120)
    assert len(_naming(ch_client, org, ERIN)) == 1
    # Each brief derived before the erasure names the account: one landed, the rest wait.
    before = list(briefs)
    assert len(before) > 1 and all(b["accounts"] == [ERIN] for b in before), before
    # The account is erased under a spelling with upper-case letters.
    finished = await api.erase("user_id", "Erin@Example.com")
    assert finished["residue_count"] == 0, finished
    erased.set()
    done = await asyncio.gather(*passes)
    assert sum(d["failed"] for d in done) == 0, done
    # None of the briefs that waited was stored, and the one that landed is deleted.
    assert _naming(ch_client, org, ERIN) == set()
    assert _tasks(ch_client, org, REMINDER_ACCOUNTS, spellings=[ERIN]) == set()

    # A pass after the erasure reminds each namespace of its item, naming nobody.
    monkeypatch.setattr(reminder_tasks, "post_weekly", post_weekly)
    await own_passes(now)
    found = _reminders(ch_client, org)
    assert sorted(found) == names and all(len(ids) == 1 for ids in found.values()), found
    assert _naming(ch_client, org, ERIN) == set()


# ---------------------------------------------------------------- what else waits


async def _brief_of(api: _Api, namespace: str, inbox: str, week: str) -> dict[str, Any]:
    """The brief of the namespace's reminder of `week`, as `task.list` serves it."""
    listed = await api.post("task.list", namespace=namespace, inbox=inbox, kinds=[REMINDER_KIND])
    (brief,) = [t["brief"] for t in listed["tasks"] if t["brief"]["week"] == week]
    return dict(brief)


async def _pending_draft(org: str, namespace: str, term: str, body: str, now: datetime) -> str:
    """A pending definition draft of `term` in the review queue, and its id. An empty
    `body` is the row a redaction leaves: pending, with no text."""
    from server.memory.store import learnings
    from server.memory.store.rows import next_version

    draft_id = str(uuid.uuid4())
    await learnings.insert_row(
        {
            "org": org,
            "namespace": namespace,
            "candidate_id": draft_id,
            "memory_key": f"definition/{term}",
            "memory_type": "definition",
            "proposed_value": json.dumps({"term": term, "body": body}) if body else "",
            "supporter_count": 0,
            "confidence_avg": 1.0,
            "supporters": [],
            "rationale": "asked three times" if body else "",
            "source_kind": "knowledge_gap",
            "agent": "-",
            "status": "pending",
            "proposed_at": now,
            "version": next_version(),
        }
    )
    return draft_id


async def test_a_draft_that_holds_no_text_is_not_counted(
    api: _Api, ch_client: Any, own_passes: Pass
) -> None:
    """Fails when a pending draft whose text a redaction blanked is counted: it is not
    open for review, and a weekly task would ask for a review of nothing."""
    org, ns = api.org, "waiting-blank"
    inbox = await _reminded(api, ns)
    now = naive_utc_now()
    await _pending_draft(org, ns, f"churn-{uuid.uuid4().hex[:8]}", "", now)
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (1, 0, 0), done
    assert _reminders(ch_client, org) == {}

    # A draft that holds its text posts, and is the one draft counted.
    await _pending_draft(
        org, ns, f"churn-{uuid.uuid4().hex[:8]}", "Customers lost in a month.", now
    )
    done = await own_passes(now)
    assert (done["posted"], done["failed"]) == (1, 0), done
    brief = await _brief_of(api, ns, inbox, reminder_rules.week_key(now))
    assert brief["waiting"] == {**NOTHING_ELSE, "drafts_pending": 1}
    assert brief["objective"] == f"Waiting in {ns}: 1 draft to review."


def _filed_earlier(ch_client: Any, org: str, namespace: str, key: str, hours: int) -> None:
    """The row of `key` says it was created `hours` earlier than it says now."""
    ch_client.command(
        "INSERT INTO loom.memory SELECT * REPLACE "
        "(created_at - toIntervalHour({hours:UInt32}) AS created_at, version + 1 AS version) "
        "FROM loom.memory FINAL WHERE org = {org:String} AND namespace = {ns:String} "
        "AND memory_key = {key:String}",
        parameters={"org": org, "ns": namespace, "key": key, "hours": hours},
    )


async def test_a_proposal_posts_once_it_has_waited_14_whole_days(
    api: _Api, ch_client: Any, own_passes: Pass
) -> None:
    """Fails when the age of the oldest pending proposal counts the midnights between
    its filing and the pass: 13 days and 23 hours are 13 days at any hour of the day,
    and post nothing."""
    org, ns = api.org, "waiting-age"
    inbox = await _reminded(api, ns)
    now = naive_utc_now()
    key = "runbook/restore"
    filed = await api.post(
        "memory.set",
        namespace=ns,
        agent="-",
        memory_key=key,
        value=f"Restore from the snapshot, note {uuid.uuid4().hex}.",
        proposed=True,
    )
    assert filed["status"] == "proposed"
    _filed_earlier(ch_client, org, ns, key, hours=13 * 24 + 23)
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (1, 0, 0), done
    assert _reminders(ch_client, org) == {}

    # Two hours more and the proposal has waited 14 days: it posts.
    _filed_earlier(ch_client, org, ns, key, hours=2)
    done = await own_passes(now)
    assert (done["posted"], done["failed"]) == (1, 0), done
    brief = await _brief_of(api, ns, inbox, reminder_rules.week_key(now))
    assert brief["waiting"] == {
        **NOTHING_ELSE,
        "proposals_pending": 1,
        "proposals_oldest_days": 14,
    }
    assert brief["objective"] == f"Waiting in {ns}: 1 pending proposal (oldest 14 days)."


async def test_next_weeks_task_shows_the_proposal_the_report_and_the_draft(
    api: _Api, ch_client: Any, own_passes: Pass
) -> None:
    """Fails when a proposal that has waited 15 days, an open report or a pending
    definition draft is missing from the next week's task, when a proposal filed today
    or a count of zero causes a post, when a report alone causes none, or when a key,
    a term or a text of what is counted reaches the task."""
    org, main, other = api.org, "waiting-main", "waiting-other"
    inbox, other_inbox = await _reminded(api, main), await _reminded(api, other)
    _put_under_stewardship(ch_client, org, [main])
    now = naive_utc_now()
    week, next_week = reminder_rules.week_key(now), reminder_rules.week_key(now + timedelta(days=7))

    # This week: the item under stewardship posts for `main`, with the zeros beside it.
    proposal_key, proposal_text = "runbook/failover", f"Fail over by hand, note {uuid.uuid4().hex}."
    filed = await api.post(
        "memory.set",
        namespace=main,
        agent="-",
        memory_key=proposal_key,
        value=proposal_text,
        proposed=True,
    )
    assert filed["status"] == "proposed"
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (2, 1, 0), done
    first = await _brief_of(api, main, inbox, week)
    # A proposal filed today is counted and has waited no whole day.
    assert first["waiting"] == {**NOTHING_ELSE, "proposals_pending": 1}
    assert first["objective"] == (
        f"Waiting in {main}: 1 item unavailable, 1 with nobody to act, 1 pending proposal."
    )
    # `other` holds nothing: zeros post nothing.
    assert _reminders(ch_client, org).keys() == {main}

    # The proposal's row says it was created 15 days ago: the age is the store's clock.
    _filed_earlier(ch_client, org, main, proposal_key, hours=15 * 24)
    problem = f"The refund policy is missing, note {uuid.uuid4().hex}."
    for namespace in (main, other):
        report = await api.post(
            "knowledge.reports.submit", namespace=namespace, kind="missing", problem=problem
        )
        assert report["state"] == "open"
    term = f"net-revenue-retention-{uuid.uuid4().hex[:8]}"
    draft_id = await _pending_draft(org, main, term, "Revenue kept from a cohort.", now)

    # The next week: each namespace gets its task, and the earlier one gives way.
    done = await own_passes(now + timedelta(days=7))
    assert (done["namespaces"], done["posted"], done["cancelled"], done["failed"]) == (
        2,
        2,
        1,
        0,
    ), done
    brief = await _brief_of(api, main, inbox, next_week)
    assert brief["waiting"] == {
        **NOTHING_ELSE,
        "proposals_pending": 1,
        "proposals_oldest_days": 15,
        "reports_open": 1,
        "drafts_pending": 1,
    }
    assert brief["objective"] == (
        f"Waiting in {main}: 1 item unavailable, 1 with nobody to act, "
        "1 pending proposal (oldest 15 days), "
        "1 open report, 1 draft to review."
    )
    # A report alone posts, with no item under stewardship.
    alone = await _brief_of(api, other, other_inbox, next_week)
    assert alone["waiting"] == {**NOTHING_ELSE, "reports_open": 1}
    assert alone["objective"] == f"Waiting in {other}: 1 open report."
    assert alone["stewardship"]["missing"] == 0 and alone["accounts"] == []
    # Numbers only: no key, term or text of the proposal, the report or the draft is in
    # any row version of any task of the org.
    for word in (proposal_key, proposal_text, problem, term, draft_id, "Revenue kept"):
        assert _tasks(ch_client, org, "position(brief, {word:String}) > 0", word=word) == set()
        assert _tasks(ch_client, org, "position(title, {word:String}) > 0", word=word) == set()


def _open_document_draft(
    ch_client: Any, org: str, namespace: str, uri: str, base: int, made: datetime
) -> str:
    """An agent's open draft of `uri` on revision `base`, made at `made`, and its id."""
    from server.memory.store.rows import next_version

    draft_id = str(uuid.uuid4())
    ch_client.command(
        "INSERT INTO loom.document_drafts (org, namespace, source_uri, draft_id, actor, "
        "content, content_sha256, change_note, base_revision, state, created_at, updated_at, "
        "version) VALUES ({org:String}, {ns:String}, {uri:String}, {id:UUID}, "
        "'process:docs-bot', 'Raise the limit to 50.', '', 'raises the limit', "
        "{base:UInt64}, 'open', {made:DateTime64(3)}, {made:DateTime64(3)}, {v:UInt64})",
        parameters={
            "org": org,
            "ns": namespace,
            "uri": uri,
            "id": draft_id,
            "base": base,
            "made": made,
            "v": next_version(),
        },
    )
    return draft_id


async def test_an_open_document_draft_posts_with_its_age_and_an_outdated_one_does_not(
    api: _Api, ch_client: Any, own_passes: Pass
) -> None:
    """AC 50: fails when an agent's document draft that waits for a person is missing
    from the week's task or its age, when its address, note or id reaches the task, or
    when a draft a later revision outdated is still counted."""
    org, ns = api.org, "waiting-document-draft"
    inbox = await _reminded(api, ns)
    now = naive_utc_now()
    uri = "runbooks/limits.md"
    await api.post(
        "knowledge.upsert", namespace=ns, source_uri=uri, title="Limits", content="Limit: 5.\n"
    )
    draft_id = _open_document_draft(ch_client, org, ns, uri, 1, now - timedelta(days=8, hours=1))
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (1, 1, 0), done
    brief = await _brief_of(api, ns, inbox, reminder_rules.week_key(now))
    assert brief["waiting"] == {
        **NOTHING_ELSE,
        "document_drafts_pending": 1,
        "document_drafts_oldest_days": 8,
    }
    assert brief["objective"] == f"Waiting in {ns}: 1 document draft to review (oldest 8 days)."
    for word in (uri, draft_id, "raises the limit", "Raise the limit"):
        assert _tasks(ch_client, org, "position(brief, {word:String}) > 0", word=word) == set()
        assert _tasks(ch_client, org, "position(title, {word:String}) > 0", word=word) == set()

    # A person publishes revision 2 over the draft's base: it reads outdated and nothing
    # waits the next week.
    await api.post(
        "knowledge.upsert",
        namespace=ns,
        source_uri=uri,
        title="Limits",
        content="Limit: 6.\n",
        expected_revision=1,
    )
    done = await own_passes(now + timedelta(days=7))
    assert (done["posted"], done["failed"]) == (0, 0), done


_NAMESPACE_COLUMNS = ["org", "namespace", "owner_email", "reminder_inbox"]
_INBOX_COLUMNS = ["org", "inbox", "owner_agent", "owner_namespace", "version"]
# The most statements one namespace's turn may send, by what the turn does.
_HOLDS_THE_WEEKS_TASK, _POSTS_NOTHING, _POSTS = 6, 20, 40


def _statements(ch_client: Any, tag: str, since: datetime) -> dict[str, int]:
    """The statements that finished under `tag` since `since`, counted by the namespace
    the tag names after it, from `system.query_log`."""
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    rows = ch_client.query(
        "SELECT extract(log_comment, {named:String}) AS namespace, count() AS statements "
        "FROM system.query_log "
        "WHERE type = 'QueryFinish' AND is_initial_query "
        "AND event_time >= {since:DateTime} AND startsWith(log_comment, {tag:String}) "
        "GROUP BY namespace",
        parameters={
            "named": "(load-\\d{4})",
            "tag": tag,
            "since": since.replace(tzinfo=None, microsecond=0),
        },
    ).result_rows
    return {str(namespace): int(statements) for namespace, statements in rows}


@pytest.mark.slow
async def test_a_pass_over_500_namespaces_stays_inside_its_budget(
    api: _Api, ch_client: Any, own_passes: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """500 namespaces that named an inbox, 50 of them with an item that waits. Fails
    when a pass does not reach the last namespace inside the time it may start a turn
    in, posts another number of tasks than 50, or sends more statements for a namespace
    than its turn is bound to: one that holds the week's task and no open reminder is
    settled by the worker's own two reads, one with nothing waiting by its counts."""
    org = api.org
    names = [f"load-{i:04d}" for i in range(500)]
    waiting = names[::10]
    assert len(waiting) == 50
    # The registry rows and the inboxes, as `namespace.register` and `inbox.register`
    # store them: 1,500 calls would test the pace of the calls, not the pass.
    ch_client.insert(
        "loom.namespaces",
        [[org, name, OWNER, f"{name}-reviews"] for name in names],
        column_names=_NAMESPACE_COLUMNS,
    )
    ch_client.insert(
        "loom.task_inboxes",
        [[org, f"{name}-reviews", "reviewer", name, 1] for name in names],
        column_names=_INBOX_COLUMNS,
    )
    _put_under_stewardship(ch_client, org, waiting)
    now = naive_utc_now()
    (since,) = ch_client.query("SELECT now()").result_rows[0]

    # Each turn's statements carry the worker's tag, then the org, the pass and the
    # namespace, so the log counts them a namespace and no other test's are counted.
    turn = reminder_pass._turn
    tag = f"worker.{reminder_pass.WORKER} {org}"
    passes = 0

    async def tagged(org_: str, namespace: str, *rest: Any) -> None:
        with query_tag(f"{tag} pass-{passes} {namespace}"):
            await turn(org_, namespace, *rest)

    monkeypatch.setattr(reminder_pass, "_turn", tagged)

    async def timed() -> tuple[dict[str, int], float, dict[str, int]]:
        nonlocal passes
        passes += 1
        started = time.monotonic()
        done = await own_passes(now)
        took = time.monotonic() - started
        return done, took, _statements(ch_client, f"{tag} pass-{passes} ", since)

    done, took, sent = await timed()
    assert done == {
        "namespaces": 500,
        "posted": 50,
        "cancelled": 0,
        "skipped": 0,
        "busy": 0,
        "failed": 0,
    }
    assert took < reminder_pass.START_SECONDS == 600
    assert sorted(_reminders(ch_client, org)) == waiting
    assert sorted(sent) == names
    posting = max(sent[name] for name in waiting)
    quiet = max(sent[name] for name in names if name not in waiting)
    assert posting <= _POSTS and quiet <= _POSTS_NOTHING, (posting, quiet)

    # Each reminder is dismissed, as a reader of the inbox would: the 50 namespaces then
    # hold the week's task and no open reminder.
    posted = await task_repo.list_tasks(org, kinds=[REMINDER_KIND], limit=len(names))
    assert len(posted) == 50
    for task in posted:
        assert await reminder_tasks.cancel_reminder(task, "read")

    again, took_again, sent_again = await timed()
    assert again == {**done, "posted": 0}
    assert took_again < reminder_pass.START_SECONDS
    settled = max(sent_again[name] for name in waiting)
    quiet_again = max(sent_again[name] for name in names if name not in waiting)
    assert settled <= _HOLDS_THE_WEEKS_TASK and quiet_again <= _POSTS_NOTHING, (
        settled,
        quiet_again,
    )
    print(
        "\nnamespace-reminder-load "
        + json.dumps(
            {
                "first_pass_s": round(took, 1),
                "second_pass_s": round(took_again, 1),
                "statements_posting": posting,
                "statements_nothing_waits": max(quiet, quiet_again),
                "statements_holds_the_weeks_task": settled,
            },
            sort_keys=True,
        )
    )


# ---------------------------------------------------------------- withheld sources


class _Rows:
    """What a store function would insert, kept by table: the row builders of the
    store make the rows and the test writes each table's in one insert."""

    def __init__(self) -> None:
        self.by_table: dict[str, list[dict[str, Any]]] = {}

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self.by_table.setdefault(table, []).extend(rows)


async def _assigned_sources(org: str, verified: dict[str, timedelta]) -> dict[str, datetime]:
    """One source assigned to a worker subject in each namespace of `verified`, whose
    worker last ended a turn without an error that long ago: the registry row as the
    assign op stores it and the sync state as a turn's commit does. The states go in
    first, so no read finds a source without its state. Answers each namespace's stamp.
    The caller names the org to `worker_source_org`, which removes the registry rows."""
    rows = _Rows()
    stamps: dict[str, datetime] = {}
    for namespace, ago in verified.items():
        source = _stamp_source(org, namespace)
        stamps[namespace] = (datetime.now(UTC) - ago).replace(microsecond=0)
        at = stamps[namespace].isoformat()
        detail = {"status": "ok", "verified_at": at, "turn_ended_at": at}
        await sources_store.write_state(
            org, namespace, source.name, state_value="", detail=detail, ch=rows
        )
        await sources_store.insert_assigned_source(source, ch=rows)
    for table in (sources_store.STATE_TABLE, sources_store.TABLE):
        await get_client().insert(table, rows.by_table[table])
    return stamps


def _due(stamp: datetime) -> int:
    """The epoch second at which the copies of a source last verified at `stamp` are due
    for deletion, at the bound the test's process and the server share."""
    return int(copy_freshness.times(stamp).delete_at.timestamp())


def _clause(stamp: datetime, sources: int = 1) -> str:
    counted = "1 source" if sources == 1 else f"{sources} sources"
    day = copy_freshness.times(stamp).delete_at.date().isoformat()
    return f"{counted} with withheld copies (first deletion due {day})"


async def test_a_withheld_source_is_counted_with_its_deletion_time_and_posts_the_task(
    api: _Api, ch_client: Any, mint_test_token: Any, own_passes: Pass, worker_source_org: Any
) -> None:
    """Fails when a source two days unverified causes no task, when the task lacks the
    count or the time its copies are deleted at, when a second pass posts again, when
    the source's name or id reaches the task, or when a token of another organization
    reads the task."""
    org, ns = worker_source_org(api.org), "sources-late"
    inbox = await _reminded(api, ns)
    stamp = (await _assigned_sources(org, {ns: timedelta(days=2)}))[ns]
    now = naive_utc_now()
    assert await own_passes(now) == {
        "namespaces": 1,
        "posted": 1,
        "cancelled": 0,
        "skipped": 0,
        "busy": 0,
        "failed": 0,
    }
    listed = await api.post("task.list", namespace=ns, inbox=inbox, kinds=[REMINDER_KIND])
    (row,) = listed["tasks"]
    task = (await api.post("task.get", namespace=ns, task_id=row["task_id"]))["task"]
    waiting = task["brief"]["waiting"]
    assert waiting == {**NOTHING_ELSE, "sources_withheld": 1, "sources_delete_at": _due(stamp)}
    # Five days ahead at the default bounds: seven days from a stamp two days old.
    ahead = waiting["sources_delete_at"] - now.replace(tzinfo=UTC).timestamp()
    assert timedelta(days=5, minutes=-10).total_seconds() < ahead <= 5 * 86_400, ahead
    assert task["brief"]["objective"] == f"Waiting in {ns}: {_clause(stamp)}."
    assert row["brief"] == task["brief"]

    # A second pass of the week posts none.
    assert (await own_passes(now + timedelta(minutes=5)))["posted"] == 0
    assert _reminders(ch_client, org) == {ns: {row["task_id"]}}

    # Numbers only: the source's name and its id are in no row version of the task.
    (source_id,) = ch_client.query(
        "SELECT toString(source_id) FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
    ).result_rows[0]
    for word in ("notes", source_id, "source-doc:", "sa:stamp-worker"):
        assert _tasks(ch_client, org, "position(brief, {word:String}) > 0", word=word) == set()
        assert _tasks(ch_client, org, "position(title, {word:String}) > 0", word=word) == set()

    # A token of a second organization reads nothing of it.
    far_org = unique_org("reminder-far")
    stranger = mint_test_token(org=far_org, namespaces=["*"], roles=["org_admin", "admin"])
    far = await api.send("task.get", stranger, namespace=ns, task_id=row["task_id"])
    assert far.status_code in (200, 403), far.text
    assert far.status_code == 403 or far.json()["found"] is False, far.text
    assert "sources_withheld" not in far.text
    listing = await api.send("task.list", stranger, namespace=ns, inbox=inbox)
    assert listing.status_code in (403, 404), listing.text
    assert "sources_withheld" not in listing.text


async def test_no_withheld_source_adds_no_key(
    api: _Api, ch_client: Any, own_passes: Pass, worker_source_org: Any
) -> None:
    """Fails when a source verified an hour ago posts a task, or when the task another
    count causes carries a zero or a deletion time for it."""
    org, ns = worker_source_org(api.org), "sources-fresh"
    inbox = await _reminded(api, ns)
    await _assigned_sources(org, {ns: timedelta(hours=1)})
    now = naive_utc_now()
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (1, 0, 0), done
    assert _reminders(ch_client, org) == {}

    problem = f"The refund policy is missing, note {uuid.uuid4().hex}."
    report = await api.post(
        "knowledge.reports.submit", namespace=ns, kind="missing", problem=problem
    )
    assert report["state"] == "open"
    done = await own_passes(now)
    assert (done["posted"], done["failed"]) == (1, 0), done
    brief = await _brief_of(api, ns, inbox, reminder_rules.week_key(now))
    assert brief["waiting"] == {**NOTHING_ELSE, "reports_open": 1}
    assert brief["objective"] == f"Waiting in {ns}: 1 open report."


async def test_stamps_that_cannot_be_read_skip_the_namespace_for_that_pass(
    api: _Api,
    ch_client: Any,
    own_passes: Pass,
    worker_source_org: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a namespace whose stamps cannot be read is posted from its other
    counts, is counted as holding no withheld source or every source, stops the
    namespace after it, or is not posted by the next pass that reads them."""
    org, unread, read = worker_source_org(api.org), "sources-a-unread", "sources-b-read"
    inboxes = {ns: await _reminded(api, ns) for ns in (unread, read)}
    stamps = await _assigned_sources(org, dict.fromkeys((unread, read), timedelta(days=2)))
    # Another count waits in each, so a turn that dropped the sources would still post.
    for ns in (unread, read):
        problem = f"The refund policy is missing, note {uuid.uuid4().hex}."
        await api.post("knowledge.reports.submit", namespace=ns, kind="missing", problem=problem)
    now = naive_utc_now()

    # The registry read fails for one namespace, in this process, where the pass runs.
    assigned_in = sources_store.assigned_in

    async def down_for_one(org_: str, namespaces: list[str], **more: Any) -> Any:
        if unread in namespaces:
            raise ConnectionError("the registry cannot be read")
        return await assigned_in(org_, namespaces, **more)

    monkeypatch.setattr(sources_store, "assigned_in", down_for_one)
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (2, 1, 1), done
    assert _reminders(ch_client, org).keys() == {read}
    monkeypatch.setattr(sources_store, "assigned_in", assigned_in)

    # The next pass reads the stamps and posts the namespace it skipped, once.
    done = await own_passes(now)
    assert (done["namespaces"], done["posted"], done["failed"]) == (2, 1, 0), done
    assert [len(ids) for ids in _reminders(ch_client, org).values()] == [1, 1]
    week = reminder_rules.week_key(now)
    for ns in (unread, read):
        brief = await _brief_of(api, ns, inboxes[ns], week)
        withheld = {"sources_withheld": 1, "sources_delete_at": _due(stamps[ns])}
        assert brief["waiting"] == {**NOTHING_ELSE, "reports_open": 1, **withheld}
        assert brief["objective"] == f"Waiting in {ns}: 1 open report, {_clause(stamps[ns])}."


_ROUND_NAMESPACES, _ROUND_WITHHELD = 2000, 200
# Seconds a pass of the round may start turns in: far under the worker's 600, so the
# round takes several passes and each continues after the cursor of the one before.
_ROUND_START_SECONDS = 5


def _stamp_reads(ch_client: Any, org: str, since: datetime) -> dict[tuple[str, str], int]:
    """The statements of the stamp read (query tag `knowledge.copy_stamps`) that named
    the org since `since`, counted by the table read and the namespace named."""
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    rows = ch_client.query(
        "SELECT tables[1] AS read, extract(query, {named:String}) AS namespace, count() AS n "
        "FROM system.query_log "
        "WHERE type = 'QueryFinish' AND is_initial_query "
        "AND event_time >= {since:DateTime} "
        "AND startsWith(log_comment, 'knowledge.copy_stamps') "
        "AND position(query, {org:String}) > 0 GROUP BY read, namespace",
        parameters={
            "named": "(round-\\d{4})",
            "org": org,
            "since": since.replace(tzinfo=None, microsecond=0),
        },
    ).result_rows
    return {(str(read), str(namespace)): int(n) for read, namespace, n in rows}


@pytest.mark.slow
async def test_a_round_over_2000_namespaces_reads_each_namespaces_stamps_once(
    api: _Api,
    ch_client: Any,
    own_passes: Pass,
    worker_source_org: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """2,000 namespaces that named an inbox, each with one assigned source, 200 of them
    withheld. A pass stops starting namespaces at its budget and the next continues
    after its cursor. Fails when, over one round, a namespace is derived twice or not
    at all, its stamps are read by more than one registry statement and one state
    statement, or another number of tasks than 200 carries the key. Then eight passes
    at once over the 200 namespaces, the stamp read failing for the first: fails when
    that pass posts or cancels a task (stamps read as no withheld source cancel the
    week's task as `nothing waits`), or a namespace ends with another number of tasks
    of the week than one."""
    org = worker_source_org(api.org)
    names = [f"round-{i:04d}" for i in range(_ROUND_NAMESPACES)]
    withheld = names[:: _ROUND_NAMESPACES // _ROUND_WITHHELD]
    assert len(withheld) == _ROUND_WITHHELD
    ch_client.insert(
        "loom.namespaces",
        [[org, name, OWNER, f"{name}-reviews"] for name in names],
        column_names=_NAMESPACE_COLUMNS,
    )
    ch_client.insert(
        "loom.task_inboxes",
        [[org, f"{name}-reviews", "reviewer", name, 1] for name in names],
        column_names=_INBOX_COLUMNS,
    )
    late, fresh = timedelta(days=2), timedelta(hours=1)
    stamps = await _assigned_sources(
        org, {name: late if name in set(withheld) else fresh for name in names}
    )
    now = naive_utc_now()
    (since,) = ch_client.query("SELECT now()").result_rows[0]

    derive = reminder_pass.stewardship.attention
    derived: dict[str, int] = {}

    async def counted(org_: str, namespace: str, at: datetime) -> Any:
        derived[namespace] = derived.get(namespace, 0) + 1
        return await derive(org_, namespace, at)

    monkeypatch.setattr(reminder_pass.stewardship, "attention", counted)
    monkeypatch.setattr(reminder_pass, "START_SECONDS", _ROUND_START_SECONDS)

    # One round, as the supervisor runs it: each pass resumes at the cursor the pass
    # before left, and the pass that reaches the end of the list leaves the start.
    total = dict.fromkeys(("namespaces", "posted", "cancelled", "skipped", "busy", "failed"), 0)
    cursor, passes, start = "", 0, json.dumps(["", ""])
    started = time.monotonic()
    while cursor != start:
        ctx = pass_context.begin(reminder_pass.WORKER, resume_cursor=cursor)
        try:
            done = await reminder_pass.run(now)
        finally:
            pass_context.clear()
        assert ctx.cursor and ctx.cursor != cursor, (passes, done)
        cursor, passes = ctx.cursor, passes + 1
        total = {key: total[key] + done[key] for key in total}
    round_s = time.monotonic() - started
    assert passes > 1
    assert total == {
        "namespaces": _ROUND_NAMESPACES,
        "posted": _ROUND_WITHHELD,
        "cancelled": 0,
        "skipped": 0,
        "busy": 0,
        "failed": 0,
    }
    assert derived == dict.fromkeys(names, 1)
    reads = _stamp_reads(ch_client, org, since)
    assert reads == {
        (table, name): 1
        for table in (sources_store.TABLE, sources_store.STATE_TABLE)
        for name in names
    }, sorted(reads.items())[:5]
    carrying = ch_client.query(
        "SELECT namespace, JSONExtractInt(brief, 'waiting', 'sources_withheld'), "
        "JSONExtractInt(brief, 'waiting', 'sources_delete_at') FROM loom.tasks FINAL "
        "WHERE org = {org:String} ORDER BY namespace",
        parameters={"org": org},
    ).result_rows
    assert carrying == [(name, 1, _due(stamps[name])) for name in withheld]

    # Eight passes at once over the namespaces that hold a task; the first cannot read
    # a stamp. Each pass is a task of its own, so the mark is the first pass's alone.
    monkeypatch.setattr(reminder_pass, "START_SECONDS", 600)
    selection = reminder_pass.store.named_inboxes
    holding = set(withheld)

    async def of_the_withheld(after: tuple[str, str], limit: int) -> list[tuple[str, str, str]]:
        # A full page of them, so the pass does not take a short page for the list's end.
        found: list[tuple[str, str, str]] = []
        while len(found) < limit:
            page = await selection(after, limit)
            found += [row for row in page if row[1] in holding]
            if len(page) < limit:
                break
            after = (page[-1][0], page[-1][1])
        return found[:limit]

    monkeypatch.setattr(reminder_pass.store, "named_inboxes", of_the_withheld)
    unreadable: ContextVar[bool] = ContextVar("unreadable", default=False)
    read_stamps = copy_freshness.stamps

    async def unread(org_: str, namespaces: Any, **more: Any) -> Any:
        if unreadable.get():
            raise ConnectionError("the stamps cannot be read")
        return await read_stamps(org_, namespaces, **more)

    monkeypatch.setattr(copy_freshness, "stamps", unread)

    async def first() -> dict[str, int]:
        unreadable.set(True)
        return await own_passes(now)

    started = time.monotonic()
    blind, *others = await asyncio.gather(first(), *(own_passes(now) for _ in range(7)))
    eight_s = time.monotonic() - started
    assert (blind["posted"], blind["cancelled"]) == (0, 0), blind
    assert blind["failed"] + blind["busy"] == blind["namespaces"] == _ROUND_WITHHELD, blind
    for done in others:
        assert (done["posted"], done["cancelled"], done["failed"]) == (0, 0, 0), done
    week = reminder_rules.week_key(now)
    kept = ch_client.query(
        "SELECT namespace, idempotency_key, status FROM loom.tasks FINAL "
        "WHERE org = {org:String} ORDER BY namespace",
        parameters={"org": org},
    ).result_rows
    assert kept == [(n, reminder_rules.idempotency_key(n, week), "blocked") for n in withheld]
    assert [len(ids) for ids in _reminders(ch_client, org).values()] == [1] * _ROUND_WITHHELD
    print(
        "\nnamespace-reminder-sources-round "
        + json.dumps(
            {
                "round_s": round(round_s, 1),
                "round_passes": passes,
                "eight_passes_s": round(eight_s, 1),
                "blind_pass_failed": blind["failed"],
                "blind_pass_busy": blind["busy"],
            },
            sort_keys=True,
        )
    )
