"""A run's live state: the label and reason computed at read time from what the run
reported, how its live-state row is merged on a report, and who may report it; and the
checks a run reported, as their summaries read them and as requirement coverage counts
them.

Pure. The label is never stored: `state_of` derives it from the `run_state` facts, the
run's status in `agent_runs` (the truth for open or closed), its checks and what it waits
on, first matching rule first (docs/architecture/run-coordination.md#states).
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, cast, get_args

from server.core.datetimes import iso_utc_ms, to_naive_utc
from server.memory.domain.trust import PROCESS_PREFIX
from server.tasks.domain.run_summary import stored_requirements

StateLabel = Literal[
    "working", "waiting_on_person", "stuck", "unknown", "completed", "failed", "cancelled"
]
Reason = Literal[
    "",
    "question",
    "task_blocked",
    "permission",
    "asked_in_session",
    "no_live_signal",
    "repeated_failure",
    "turn_ended",
    "idle",
    "completed",
    "failed",
    "cancelled",
]
# What a prompt waiting on the person may be ('' for none); a stored value outside it (a
# newer build's) reads as ''.
Waiting = Literal["", "permission", "asked_in_session"]
# Whether people outside the run's namespace may see that it runs.
Presence = Literal["on", "off"]
# How a check ended, and who reported it: the plugin's hook, the agent, or a CI job.
CheckResult = Literal["pass", "fail", "error", "skipped"]
CheckSource = Literal["hook", "agent", "ci"]
# The class a check's row is stored with, by who reported it.
CHECK_SOURCE_CLASS: Mapping[str, str] = {"hook": "observed", "agent": "asserted", "ci": "external"}
CLOSED_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})
# The order run.active lists runs in, within the caller's own and then everyone else's:
# what waits on a person, what is stuck, what works, what has not reported, what closed.
STATE_ORDER: Mapping[str, int] = {
    "waiting_on_person": 0,
    "stuck": 1,
    "working": 2,
    "unknown": 3,
    "completed": 4,
    "failed": 4,
    "cancelled": 4,
}
WAITING_VALUES: frozenset[str] = frozenset(get_args(Waiting))

# The bounds of what a run reports, on the wire and as stored: its texts, then its names.
# not a setting: every build stores and reads them alike
DOING_CHARS = 300
LAST_ACTION_CHARS = 200
BRANCH_CHARS = 200
TASK_ID_CHARS = 128
# A check's bounds: its id, name, command and summary, the requirement it covers and the
# subagent that ran it; how many one call reports, and how many distinct ids a run holds.
CHECK_ID_CHARS = 64
CHECK_NAME_CHARS = 80
CHECK_TEXT_CHARS = 300
REQUIREMENT_ID_CHARS = 40
SUBAGENT_CHARS = 128
CHECKS_PER_CALL = 50
RUN_CHECKS_MAX = 2_000  # not a setting: the distinct check ids of a run every build admits alike
# How far back run.active lists closed runs: a day for any call, 30 days for one task's
# or one pull request's.
CLOSED_WITHIN_ANY = 86_400
CLOSED_WITHIN_TASK = 2_592_000
# How far a check's `ran_at` may sit from the time the server received it; outside it, the
# check takes the receive time, so a client's clock never picks the partition it lands in.
CHECK_RAN_BEFORE = timedelta(days=30)
CHECK_RAN_AFTER = timedelta(minutes=5)

# The run_state columns a report may set; a None value keeps the stored one.
STATE_FIELDS = (
    "doing",
    "turn_open",
    "waiting",
    "last_action",
    "repo",
    "branch",
    "head_sha",
    "base_commit",
    "task_id",
)
# The fields ordered by the client's signal_seq rather than by arrival.
SIGNAL_FIELDS = ("turn_open", "waiting")
# 30 days of signal_seq milliseconds, the table's TTL: the most a report's version moves
# past stored + 1, which a begin or a client's close stays above (`lifecycle_version`).
# not a setting: part of the version rule, which every build must apply alike
MAX_SIGNAL_GAP = 2_592_000_000


@dataclass(frozen=True, slots=True)
class StateFacts:
    status: str  # agent_runs status (the truth)
    started_at: datetime
    closed_at: datetime | None  # run_state.closed_at, else agent_runs.completed_at
    turn_open: bool | None
    turn_changed_at: datetime | None
    waiting: str  # unknown stored values read as ''
    waiting_since: datetime | None
    live_signal_at: datetime | None
    last_activity_at: datetime


@dataclass(frozen=True, slots=True)
class CheckSummary:
    name: str
    latest: str  # newest non-skipped result; 'skipped' when all are
    streak: int
    failing_streak: int
    failing_since: datetime | None  # ran_at of the oldest failure in the failing streak
    failures: int
    last_ran_at: datetime
    requirements: tuple[str, ...] = ()
    # When a check of the name last failed or errored, whatever its requirement.
    last_failed_at: datetime | None = None
    # The newest pass of the name naming each requirement id.
    passed: Mapping[str, datetime] = dataclasses.field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Waits:
    open_questions: int = 0
    oldest_question_at: datetime | None = None  # created_at of the run's oldest open question
    blocked_since: datetime | None = None  # the run's task blocked on a person, since


def waits_of(questions: Iterable[Mapping[str, Any]], blocked_since: datetime | None) -> Waits:
    """What a run waits on, the same for every reader of the run: every open question it
    asked, in whichever namespace it waits (one row a namespace: `n`, `oldest`), and the
    time its task was blocked on a person, if it is."""
    asked = list(questions)
    return Waits(
        open_questions=sum(int(q["n"]) for q in asked),
        oldest_question_at=min((to_naive_utc(q["oldest"]) for q in asked), default=None),
        blocked_since=to_naive_utc(blocked_since),
    )


def oldest_question(
    questions: Iterable[Mapping[str, Any]], readable: Collection[str]
) -> dict[str, str] | None:
    """The run's oldest open question that waits in a namespace of `readable`, ties broken
    by id, as `{question_id, inbox, namespace}`; None when every one waits in another
    namespace. One row a namespace: `oldest` and `oldest_q`, the id and inbox of that
    namespace's oldest."""
    seen = [q for q in questions if q["namespace"] in readable]
    if not seen:
        return None
    first = min(seen, key=lambda q: (to_naive_utc(q["oldest"]), str(q["oldest_q"][0])))
    question_id, inbox = first["oldest_q"]
    return {"question_id": str(question_id), "inbox": str(inbox), "namespace": first["namespace"]}


def state_of(
    f: StateFacts,
    checks: Sequence[CheckSummary],
    waits: Waits,
    now: datetime,
    *,
    idle_s: int,
    streak_n: int,
) -> tuple[StateLabel, Reason, datetime]:
    """The run's state, its reason and since when; the first rule that holds wins. A
    since that is not known reads as the run's start."""
    label, reason, since = _first_rule(f, checks, waits, now, idle_s=idle_s, streak_n=streak_n)
    return label, reason, since or f.started_at


def _first_rule(
    f: StateFacts,
    checks: Sequence[CheckSummary],
    waits: Waits,
    now: datetime,
    *,
    idle_s: int,
    streak_n: int,
) -> tuple[StateLabel, Reason, datetime | None]:
    if f.status in CLOSED_STATUSES:
        return cast(StateLabel, f.status), cast(Reason, f.status), f.closed_at
    if waits.open_questions > 0:
        return "waiting_on_person", "question", waits.oldest_question_at
    if waits.blocked_since is not None:
        return "waiting_on_person", "task_blocked", waits.blocked_since
    if f.waiting in ("permission", "asked_in_session"):
        return "waiting_on_person", cast(Reason, f.waiting), f.waiting_since
    if f.live_signal_at is None:
        # No live signal: never stuck and never turn_ended, however old the run is.
        return "unknown", "no_live_signal", f.started_at
    failing = [c for c in checks if streak_n > 0 and c.failing_streak >= streak_n]
    if failing:
        since = min((c.failing_since for c in failing if c.failing_since), default=None)
        return "stuck", "repeated_failure", since
    if f.turn_open is False:
        return "waiting_on_person", "turn_ended", f.turn_changed_at
    idle = timedelta(seconds=idle_s)
    if f.turn_open is True and idle_s > 0 and now - f.last_activity_at >= idle:
        return "stuck", "idle", f.last_activity_at + idle
    return "working", "", max((t for t in (f.turn_changed_at, f.live_signal_at) if t), default=None)


def signal_gap(stored_seq: int, seq: int | None) -> int:
    """How far the version of a report moves past stored + 1: the growth of the stored
    signal_seq, 0 without a signal or before the first, at most 30 days. Two reports read
    from one row then order by their signals, unless both are 30 days or more past the
    stored one: both take the cap, and the one inserted last stands."""
    if seq is None or stored_seq <= 0:
        return 0
    return min(max(seq - stored_seq, 0), MAX_SIGNAL_GAP)


def lifecycle_version(stored_version: int, clock_ns: int) -> int:
    """The version of a begin or a client's close over a row at `stored_version`: the
    clock, and one above the most a report built from that row or an older one takes
    (stored + 1 + MAX_SIGNAL_GAP), so no such report stands over it under FINAL, whatever
    the insert order or the age of the run's last signal."""
    return max(clock_ns, stored_version + 2 + MAX_SIGNAL_GAP)


def merge_progress(
    stored: Mapping[str, Any],
    changes: Mapping[str, Any],
    now: datetime,
    *,
    signal_seq: int | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """The next run_state row and the fields left out. Every column of `stored`, with
    `changes` applied (a None value keeps), except a turn or wait value whose `signal_seq`
    is older than the stored one (each named "<field>: older signal"). The stored
    signal_seq becomes the larger of the two; live_signal_at is kept or set to now;
    last_activity_at and updated_at are now; turn_changed_at is now when turn_open changes;
    waiting_since is now when a new wait starts and None when it clears. The version is
    the stored one + 1 + `signal_gap`."""
    stored_seq = int(stored.get("signal_seq") or 0)
    older = signal_seq is not None and signal_seq < stored_seq
    row = dict(stored)
    skipped: list[str] = []
    for field, value in changes.items():
        if value is None:
            continue
        if older and field in SIGNAL_FIELDS:
            skipped.append(f"{field}: older signal")
            continue
        row[field] = value
    if row.get("turn_open") != stored.get("turn_open"):
        row["turn_changed_at"] = now
    waiting, was = str(row.get("waiting") or ""), str(stored.get("waiting") or "")
    if waiting != was:
        row["waiting_since"] = now if waiting else None
    row["signal_seq"] = max(stored_seq, signal_seq or 0)
    row["live_signal_at"] = stored.get("live_signal_at") or now
    row["last_activity_at"] = row["updated_at"] = now
    row["version"] = int(stored.get("version") or 0) + 1 + signal_gap(stored_seq, signal_seq)
    return row, skipped


def state_writer_ok(caller: str, run_actor: str, caller_spellings: Collection[str]) -> bool:
    """Whether `caller` may report the run's live state: the run's own person, in any of
    their spellings, or anyone for a service run (`process:`)."""
    return (
        run_actor.startswith(PROCESS_PREFIX) or caller == run_actor or run_actor in caller_spellings
    )


def known_waiting(value: object) -> Waiting:
    """A stored wait as this build reads it: a value it does not know (a newer build's)
    reads as '' (no wait)."""
    text = str(value or "")
    return cast(Waiting, text) if text in WAITING_VALUES else ""


def known_presence(value: object) -> Presence:
    """A stored presence choice as this build reads it: anything but `on` reads as `off`,
    so an unknown value publishes nothing."""
    return "on" if value == "on" else "off"


# What the summaries read answers for a time no row holds (`maxIf` over no row).
_EPOCH = datetime(1970, 1, 1)


def check_ran_at(ran_at: datetime | None, now: datetime) -> datetime:
    """When a check ran, as stored: `ran_at` in naive UTC to the millisecond while it lies
    within `CHECK_RAN_BEFORE` before `now` and `CHECK_RAN_AFTER` after it, else `now`."""
    at = to_naive_utc(ran_at)
    if at is None or not now - CHECK_RAN_BEFORE <= at <= now + CHECK_RAN_AFTER:
        return now
    return at.replace(microsecond=at.microsecond // 1000 * 1000)


def derived_check_id(run_id: str, name: str, command: str, ran_at: datetime) -> str:
    """The id of a check its client sent none for: the same run, name, command and
    `ran_at` derive the same id, so a replay of it is stored once."""
    key = f"{run_id}|{name}|{command}|{ran_at.isoformat()}"
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def check_summaries(
    rows: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str], list[CheckSummary]]:
    """The rows the summaries read answers (one per run and check name), mapped to
    `CheckSummary` by `(namespace, run_id)`. A time the read answers as the epoch, or 0
    milliseconds, is none."""
    out: dict[tuple[str, str], list[CheckSummary]] = {}
    for row in rows:
        names, times = row["req_pass"]
        summary = CheckSummary(
            name=str(row["name"]),
            latest=str(row["latest_result"]),
            streak=int(row["streak_n"]),
            failing_streak=int(row["failing_n"]),
            failing_since=_from_ms(int(row["failing_since_ms"])),
            failures=int(row["failures"]),
            last_ran_at=to_naive_utc(row["last_ran_at"]),
            requirements=tuple(sorted(row["reqs"])),
            last_failed_at=_known(row["last_fail"]),
            passed={
                str(n): _EPOCH + timedelta(milliseconds=int(t))
                for n, t in zip(names, times, strict=True)
            },
        )
        out.setdefault((str(row["namespace"]), str(row["run_id"])), []).append(summary)
    return out


def coverage(requirement_ids: Iterable[str], checks: Sequence[CheckSummary]) -> dict[str, bool]:
    """Whether each requirement id is covered, in the order given: a check naming it
    passed, and no later check of that check's name failed or errored."""
    return {
        rid: any(
            (passed := c.passed.get(rid)) is not None
            and (c.last_failed_at is None or passed > c.last_failed_at)
            for c in checks
        )
        for rid in requirement_ids
    }


def requirement_views(stored: object, checks: Sequence[CheckSummary]) -> list[dict[str, Any]]:
    """The requirements a run's row stores (`stored_requirements`), each `{id, text,
    covered}` with its coverage by `checks`: what `run.get` and a linked run show."""
    items = stored_requirements(stored)
    covered = coverage((r["id"] for r in items), checks)
    return [{**r, "covered": covered[r["id"]]} for r in items]


def check_summary_views(checks: Iterable[CheckSummary]) -> list[dict[str, Any]]:
    """One `CheckSummaryView` dict per check name, sorted by name: what `run.get` and a
    linked run show of a run's checks."""
    return [
        {
            "name": c.name,
            "latest": c.latest,
            "streak": c.streak,
            "failures": c.failures,
            "last_ran_at": iso_utc_ms(c.last_ran_at),
            "requirements": list(c.requirements),
        }
        for c in sorted(checks, key=lambda c: c.name)
    ]


def touched(stored: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    """The live-state row after a report that carries only checks, from the run's own
    person: active now, one version above `stored`, and nothing else changed (a check is
    activity, not a live signal)."""
    version = int(stored.get("version") or 0) + 1
    return {**stored, "last_activity_at": now, "updated_at": now, "version": version}


def _known(at: datetime) -> datetime | None:
    naive = to_naive_utc(at)
    return None if naive <= _EPOCH else naive


def _from_ms(ms: int) -> datetime | None:
    return _EPOCH + timedelta(milliseconds=ms) if ms > 0 else None
