"""Questions an agent asks a person, and the answers that become decisions.

    async with agent.run_scope(goal="Migrate the billing job") as run:
        q = await run.ask(
            "Which retry policy should the billing job use?",
            [
                {"id": "a", "label": "Exponential backoff", "why": "Fewer duplicate charges"},
                {"id": "b", "label": "Fixed 30 s", "why": "Simpler to reason about"},
            ],
            recommended="a",
            recommended_reason="The upstream rate-limits bursts.",
        )
        await q.wait()                 # until a person answers, or it is settled or dismissed
        if q.status in ("answered", "settled_by_precedent"):
            policy = q.label

A question waits in a `questions-` inbox of the run's namespace (or the inbox `to`
names) until a writer of that namespace answers it (`answer`); the answer is recorded
there as a decision, and a later question a person already decided comes back
`settled_by_precedent` without asking. `dismiss` is `task.cancel`.

The blocking form: `SyncRunScope.ask` returns the `Question`, and the caller waits with
`sa.questions.wait(q.question_id, inbox=q.inbox)`.
"""

from __future__ import annotations

import asyncio
import builtins
import hashlib
import math
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from loom.errors import NotAppliedError, NotFound

if TYPE_CHECKING:
    from loom.agent import Agent
    from loom.run import RunScope

# The longest one poll holds the call, as the server bounds `wait_seconds`.
MAX_WAIT_SECONDS = 30
# The question inboxes' prefix, and the longest inbox name.
INBOX_PREFIX = "questions-"
_INBOX_MAX = 128
_KEPT = _INBOX_MAX - len(INBOX_PREFIX) - 1 - 8
_INBOX_CHARS = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*")
_REFUSED = re.compile(r"[^A-Za-z0-9._:-]")
# The question namespaces one `task.counts` call reads.
_COUNTED = 20
# Inboxes listed at once.
_LISTED_AT_ONCE = 5
_DISMISSED = frozenset({"cancelled", "wont_do", "failed"})


def default_inbox(namespace: str) -> str:
    """The inbox a question asked without `to` waits in, as the server names it:
    `questions-<namespace>`; past 128 characters, or with a character an inbox name
    refuses, `questions-` + the first 109 characters (refused ones as `-`) + `-` + 8 hex
    of the namespace's SHA-256."""
    name = INBOX_PREFIX + namespace
    if len(name) <= _INBOX_MAX and _INBOX_CHARS.fullmatch(name):
        return name
    digest = hashlib.sha256(namespace.encode()).hexdigest()[:8]
    return f"{INBOX_PREFIX}{_REFUSED.sub('-', namespace[:_KEPT])}-{digest}"


def _naive(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    return dt.astimezone(UTC).replace(tzinfo=None) if dt.tzinfo else dt


def status_of(
    task_status: str, outcome: Mapping[str, Any], deadline: Any, now: datetime | None = None
) -> str:
    """A question's status from its task's, as the server reads it: `done` is
    `settled_by_precedent` when an earlier decision settled it, else `answered`;
    `cancelled`, `wont_do` and `failed` are `dismissed`; any other status is `expired`
    once the deadline passed, else `open`."""
    if task_status == "done":
        return "settled_by_precedent" if outcome.get("settled_by_precedent") else "answered"
    if task_status in _DISMISSED:
        return "dismissed"
    due = _naive(deadline)
    at = _naive(now or datetime.now(UTC))
    if due is not None and at is not None and due <= at:
        return "expired"
    return "open"


def view_of(task: Mapping[str, Any], *, now: datetime | None = None) -> dict[str, Any]:
    """A `task.list` or `task.get` row of kind `question` as a question: its status, the
    brief's fields, whom it is for, and the answer as the task stores it (the choice and
    its option's label, how and when it was answered, the decision's key and namespace).
    The answer's text, note and answerer live in the decision: `QuestionsClient.get`
    serves them."""
    brief = task.get("brief") or {}
    outcome = task.get("outcome") or {}
    if not isinstance(brief, Mapping):
        brief = {}
    if not isinstance(outcome, Mapping):
        outcome = {}
    status = status_of(str(task.get("status") or ""), outcome, task.get("deadline"), now)
    options = [dict(o) for o in brief.get("options") or [] if isinstance(o, Mapping)]
    answer = None
    if str(task.get("status") or "") == "done":
        choice = str(outcome.get("choice") or "")
        label = next((str(o.get("label") or "") for o in options if o.get("id") == choice), "")
        answer = {
            "choice": choice,
            "label": label,
            "answered_via": str(outcome.get("answered_via") or ""),
            "answered_at": outcome.get("answered_at"),
            "decision_key": str(outcome.get("decision_key") or ""),
            "decision_namespace": str(outcome.get("decision_namespace") or ""),
        }
    addressed_to = str(task.get("q_addressed_to") or brief.get("addressed_to") or "")
    return {
        "question_id": str(task.get("task_id") or ""),
        "inbox": str(task.get("inbox") or ""),
        "namespace": str(task.get("namespace") or ""),
        "status": status,
        "question": str(brief.get("question") or task.get("title") or ""),
        "context": str(brief.get("context") or ""),
        "options": options,
        "recommended": str(brief.get("recommended") or ""),
        "recommended_reason": str(brief.get("recommended_reason") or ""),
        "links": dict(brief.get("links") or {}),
        "run_id": str(brief.get("run_id") or ""),
        "run_namespace": str(brief.get("run_namespace") or ""),
        "addressed_to": addressed_to,
        "for_whom": addressed_to or "anyone",
        "from_agent": str(task.get("from_agent") or ""),
        "asked_at": task.get("created_at"),
        "deadline": task.get("deadline"),
        "answer": answer,
    }


def _call_timeout(wait_seconds: int) -> float | None:
    """A call that waits on the server outlasts its wait; any other takes the default."""
    return MAX_WAIT_SECONDS + 15 if wait_seconds else None


@dataclass
class Question:
    """A question as its asker reads it. `wait`, `refresh` and `dismiss` update it in
    place; each poll sends the question's `inbox`, so the server reads it by its key."""

    question_id: str
    inbox: str
    run_id: str
    addressed_to: str
    status: str
    answer: dict[str, Any] | None
    precedents: list[dict[str, Any]]
    run_ended: bool
    next: str
    _client: QuestionsClient = field(repr=False)
    _scope: RunScope | None = field(default=None, repr=False)

    @property
    def is_open(self) -> bool:
        """True while nobody answered or dismissed it, past its deadline too."""
        return self.status in ("open", "expired")

    @property
    def label(self) -> str:
        """The answer's label: the chosen option's, or the answer's own words."""
        return str((self.answer or {}).get("label") or "")

    def _update(self, other: Question) -> Question:
        for name in ("inbox", "status", "answer", "run_ended", "next"):
            setattr(self, name, getattr(other, name))
        # A poll names the precedents by key only; the ask's rows say more.
        self.precedents = self.precedents or other.precedents
        return self

    async def wait(self, timeout_s: float | None = None) -> Question:
        """Wait until the question closes, or `timeout_s` seconds (None: until it closes;
        an `expired` question returns). Inside a run scope, a closed question is reported
        as the run's last action."""
        self._update(
            await self._client.wait(self.question_id, inbox=self.inbox, timeout_s=timeout_s)
        )
        if self._scope is not None and not self.is_open:
            from loom.run import RunScope

            # RunScope's own report: a blocking scope's `progress` would block the loop
            # this runs on.
            await RunScope.progress(self._scope, last_action=f"question {self.status}")
        return self

    async def refresh(self) -> Question:
        """Read the question again, without waiting."""
        self._update(await self._client.wait(self.question_id, inbox=self.inbox, timeout_s=0))
        return self

    async def dismiss(self, reason: str = "the asking run decided without it") -> Question:
        """Dismiss the question (`task.cancel`): nobody answers it, no decision is
        recorded."""
        await self._client.dismiss(self.question_id, reason=reason)
        return await self.refresh()


class QuestionsClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    def _base(self, namespace: str | None = None) -> dict[str, Any]:
        return {
            "org": self._agent.org,
            "namespace": namespace or self._agent.namespace,
            "agent": self._agent.agent,
        }

    def _question(self, out: Mapping[str, Any]) -> Question:
        return Question(
            question_id=str(out.get("question_id") or ""),
            inbox=str(out.get("inbox") or ""),
            run_id=str(out.get("run_id") or ""),
            addressed_to=str(out.get("addressed_to") or ""),
            status=str(out.get("status") or ""),
            answer=out.get("answer"),
            precedents=list(out.get("precedents") or []),
            run_ended=bool(out.get("run_ended")),
            next=str(out.get("next") or ""),
            _client=self,
        )

    async def ask(
        self,
        question: str,
        options: Sequence[Mapping[str, str]],
        recommended: str,
        *,
        run_id: str = "",
        recommended_reason: str = "",
        context: str = "",
        links: Mapping[str, Any] | None = None,
        to: str = "",
        deadline: datetime | str | None = None,
        force: bool = False,
        idempotency_key: str = "",
        wait_seconds: int = 0,
    ) -> Question:
        """Ask a person on the run `run_id` (default: the run the caller is inside): the
        question, 2 to 6 options (`{"id", "label", "why"}`) and the id of the one you
        recommend. A question a person already decided comes back `settled_by_precedent`
        unless `force`. `to` asks in another question inbox; `deadline` marks it
        `expired` once passed (it stays open); `wait_seconds` (up to 30) waits for the
        answer in this call."""
        from loom.run import current_run_id

        payload = self._base()
        payload.update(
            {
                "run_id": run_id or current_run_id() or "",
                "question": question,
                "options": [dict(o) for o in options],
                "recommended": recommended,
            }
        )
        optional: dict[str, Any] = {
            "recommended_reason": recommended_reason,
            "context": context,
            "links": dict(links) if links else None,
            "to": to,
            "deadline": deadline.isoformat() if isinstance(deadline, datetime) else deadline,
            "force": force,
            "idempotency_key": idempotency_key,
            "wait_seconds": min(int(wait_seconds), MAX_WAIT_SECONDS),
        }
        payload.update({k: v for k, v in optional.items() if v})
        out: dict[str, Any] = await self._agent.transport.post(
            "/v1/question.ask", payload, timeout_s=_call_timeout(wait_seconds)
        )
        return self._question(out)

    async def wait(
        self, question_id: str, *, inbox: str = "", timeout_s: float | None = None
    ) -> Question:
        """The question once it is no longer `open` (answered, settled, dismissed, or
        `expired`), or as it is when `timeout_s` seconds run out (None: no limit; 0: one
        read). Each poll sends the inbox the last answer named."""
        ends = None if timeout_s is None else time.monotonic() + max(0.0, timeout_s)
        while True:
            left = MAX_WAIT_SECONDS if ends is None else max(0.0, ends - time.monotonic())
            payload = self._base()
            payload["question_id"] = question_id
            if inbox:
                payload["to"] = inbox
            # Whole seconds, rounded up: a tail under a second waits once, not in a burst
            # of zero-wait polls.
            seconds = math.ceil(min(MAX_WAIT_SECONDS, left))
            if seconds:
                payload["wait_seconds"] = seconds
            out: dict[str, Any] = await self._agent.transport.post(
                "/v1/question.ask", payload, timeout_s=_call_timeout(seconds)
            )
            inbox = str(out.get("inbox") or inbox)
            if out.get("status") != "open" or (ends is not None and time.monotonic() >= ends):
                return self._question(out)

    async def get(self, question_id: str, *, inbox: str = "") -> Question | None:
        """The question as its asker reads it, with the answer's text, note and answerer;
        None when no question you can read has this id."""
        try:
            return await self.wait(question_id, inbox=inbox, timeout_s=0)
        except NotFound:
            return None

    async def list(
        self,
        *,
        all: bool = False,
        namespaces: Sequence[str] | None = None,
        statuses: Sequence[str] = ("blocked",),
        inboxes: Sequence[str] | None = None,
        limit: int = 100,
        newest_first: bool = False,
    ) -> dict[str, Any]:
        """The questions of `namespaces` (default: this agent's), for you or for anyone
        unless `all`, as `view_of` rows, oldest first. For open questions (the default
        `statuses`), one count names the inboxes that hold one. For statuses other than
        open, `list` reads `inboxes` when given, else only each namespace's default inbox;
        questions asked with `to` into other inboxes need `inboxes`. `inboxes_read` names
        the inboxes listed; `for_me_applied` is False when the server could not leave out
        other people's questions."""
        names = builtins.list(dict.fromkeys(namespaces or [self._agent.namespace]))
        read = names
        if inboxes is not None:
            wanted = builtins.list(dict.fromkeys(inboxes))
        elif tuple(statuses) == ("blocked",):
            try:
                wanted, read = await self._open_inboxes(names)
            except NotAppliedError:
                # A server a release behind counts no question namespaces.
                wanted = [default_inbox(ns) for ns in names]
        else:
            wanted = [default_inbox(ns) for ns in names]
        rows: builtins.list[dict[str, Any]] = []
        listed: builtins.list[str] = []
        unreadable: builtins.list[str] = []
        truncated = False
        # Whether every inbox listed so far left out other people's questions; once one
        # could not, the rest are not asked to.
        applied = True
        for at in range(0, len(wanted), _LISTED_AT_ONCE):
            batch = wanted[at : at + _LISTED_AT_ONCE]
            for_me = not all and applied
            answers = await asyncio.gather(
                *(self._listed(i, statuses, limit, newest_first, for_me) for i in batch)
            )
            for name, (found, was_applied) in zip(batch, answers, strict=True):
                if found is None:
                    unreadable.append(name)
                    continue
                applied = applied and was_applied
                listed.append(name)
                rows += [view_of(t) for t in found.get("tasks") or []]
                truncated = truncated or bool(found.get("truncated"))
        rows.sort(key=lambda r: str(r.get("asked_at") or ""), reverse=newest_first)
        return {
            "questions": rows[:limit],
            "namespaces_read": read,
            "inboxes_read": listed,
            "unreadable": unreadable,
            "truncated": truncated or len(rows) > limit,
            "for_me_applied": all or applied,
        }

    async def _open_inboxes(
        self, names: Sequence[str]
    ) -> tuple[builtins.list[str], builtins.list[str]]:
        """The inboxes that hold an open question of `names`, and the namespaces read."""
        inboxes: builtins.list[str] = []
        read: builtins.list[str] = []
        for at in range(0, len(names), _COUNTED):
            part = builtins.list(names[at : at + _COUNTED])
            out = await self._agent.tasks.counts(question_namespaces=part)
            read += [str(n) for n in out.get("question_namespaces_read") or []]
            for row in out.get("questions") or []:
                name = str(row.get("inbox") or "")
                if name and name not in inboxes:
                    inboxes.append(name)
        return inboxes, read

    async def _listed(
        self, inbox: str, statuses: Sequence[str], limit: int, newest_first: bool, for_me: bool
    ) -> tuple[dict[str, Any] | None, bool]:
        """One inbox's questions and whether `for_me` was applied; None for an inbox that
        is not there or that you cannot read."""
        tasks = self._agent.tasks
        try:
            try:
                out = await tasks.list(
                    inbox=inbox,
                    kinds=["question"],
                    statuses=builtins.list(statuses),
                    limit=limit,
                    newest_first=newest_first,
                    for_me=for_me,
                )
                return out, True
            except NotAppliedError:
                # A server a release behind lists every question of the inbox.
                out = await tasks.list(
                    inbox=inbox,
                    kinds=["question"],
                    statuses=builtins.list(statuses),
                    limit=limit,
                    newest_first=newest_first,
                )
                return out, not for_me
        except NotFound:
            return None, True

    async def answer(
        self,
        question_id: str,
        choice: str,
        *,
        text: str = "",
        note: str = "",
        namespace: str | None = None,
    ) -> dict[str, Any]:
        """Answer a question as a writer of the namespace its inbox belongs to: an option
        id, `recommended`, or `other` with `text`; `note` is recorded as the decision's
        reasoning. Without `namespace`, the task is read first for its namespace."""
        payload = self._base(namespace or await self._namespace_of(question_id))
        payload.update({"question_id": question_id, "choice": choice})
        if text:
            payload["text"] = text
        if note:
            payload["note"] = note
        out: dict[str, Any] = await self._agent.transport.post("/v1/question.answer", payload)
        return out

    async def dismiss(
        self, question_id: str, *, reason: str = "dismissed", namespace: str | None = None
    ) -> dict[str, Any]:
        """Dismiss a question (`task.cancel`): it reads `dismissed` and records no
        decision."""
        return await self._agent.tasks.cancel(
            question_id,
            reason=reason,
            namespace=namespace or await self._namespace_of(question_id),
        )

    async def _namespace_of(self, question_id: str) -> str:
        task = await self._agent.tasks.get(question_id)
        if task is None:
            raise NotFound("No question you can read has this id")
        return str(task.get("namespace") or self._agent.namespace)
