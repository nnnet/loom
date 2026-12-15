"""`loom curator status` (the Python SDK's command): one line per section and one per
finding of the `curator.status` answer, with no fact's value and no write argument on
the terminal; `--json` prints the answer whole. `loom curator mode` prints the
`namespace.register` row that sets a namespace's curator mode and sends it only with
`--apply`, with the stored owner and tags. The stewardship lines count the items that
wait and say where the weekly reminder goes."""

from __future__ import annotations

import json
import shlex
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_curator

from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES

HASH = "ab" * 32


def _item(key: str, code: str, title: str, **more: Any) -> dict[str, Any]:
    memory_id = f"id-of-{key}"
    return {
        "memory_id": memory_id,
        "memory_key": key,
        "code": code,
        "title": title,
        "count": 0,
        "ref": "",
        "apply": {
            "op": "memory.update_by_id",
            "via": "op",
            "args": {"org": "acme", "memory_id": memory_id, "if_match_sha256": HASH},
            "args_complete": False,
            "required_role": "writer",
            "guard": "if_match_sha256: the write is refused when the fact changed.",
        },
        # No field of the answer holds a fact's value. One that did would stay off the
        # terminal: the report prints the fields it names and nothing else.
        "value": f"the text of {key}",
        **more,
    }


ANSWER: dict[str, Any] = {
    "proposals": {
        "pending": 3,
        "oldest_days": 12,
        "filed_7d": 5,
        "decided_7d": 2,
        "over_scan_cap": False,
        "unavailable": "",
    },
    "flagged": {
        "items": [
            _item("refund-window", "harm_reported", "Reported harmful", count=4),
            _item("retry-policy", "graded_fails", "Relied on by runs graded fail", count=2),
        ],
        "unavailable": "",
    },
    "stale": {
        "items": [
            _item(
                "upload-backoff",
                "stale_link",
                "Linked code changed",
                ref="src/uploads/retry.py::retry_upload",
            ),
            _item("pricing-table", "source_changed", "Source document changed"),
        ],
        "unavailable": "",
    },
}

REPORT = [
    "proposals: 3 pending, oldest 12 days; 5 filed and 2 decided in the last 7 days",
    "flagged: 2",
    "  Reported harmful (4): refund-window  fix with memory.update_by_id",
    "  Relied on by runs graded fail (2): retry-policy  fix with memory.update_by_id",
    "stale: 2",
    "  Linked code changed: upload-backoff (src/uploads/retry.py::retry_upload)"
    "  fix with memory.update_by_id",
    "  Source document changed: pricing-table  fix with memory.update_by_id",
    "`python -m loom curator status --namespace support --json` prints each write's arguments.",
]


def _with_org(*lines: str) -> list[str]:
    """`lines` as a run given `--org acme` prints them: the command between the backticks
    of each ends with the option."""
    return [" --org acme`".join(line.rsplit("`", 1)) for line in lines]


# The report of a run given `--org acme`.
REPORT_ORG = [*REPORT[:-1], *_with_org(REPORT[-1])]


class _Wire:
    """A server that answers every `curator.status` with one reply and keeps the bodies."""

    def __init__(self, reply: Any, status: int = 200) -> None:
        self.reply = reply
        self.status = status
        self.bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/v1/curator.status"
        self.bodies.append(json.loads(request.content))
        return httpx.Response(self.status, json=self.reply)


def _wired[Server: Callable[[httpx.Request], httpx.Response]](
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, wire: Server
) -> Server:
    for name in ("LOOM_PROFILE", "LOOM_MENTOR_BRIEF", "LOOM_AUTO_RUN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_BASE_URL", "http://example.invalid")
    monkeypatch.setenv("LOOM_API_KEY", "private-admin-bearer")
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    real_client = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(wire)
        kwargs.pop("http2", None)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return wire


def _status(capsys: pytest.CaptureFixture[str], *args: str, prog: str = "") -> tuple[int, str, str]:
    argv = ["curator", "status", "--namespace", "support", *args]
    code = cli.main(argv, prog=prog) if prog else cli.main(argv)
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_status_prints_one_line_per_finding(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    code, out, err = _status(capsys, "--org", "acme")
    assert (code, err) == (0, "")
    assert out.split("\n") == [*REPORT_ORG, ""]
    # Every finding of the answer has its line, and the lines hold no fact's value, no
    # id and no content hash: those are the write's arguments, which `--json` prints.
    findings = [i for name in ("flagged", "stale") for i in ANSWER[name]["items"]]
    assert sum(line.startswith("  ") for line in out.split("\n")) == len(findings) == 4
    for item in findings:
        assert item["memory_key"] in out
        assert item["value"] not in out and item["memory_id"] not in out
    assert HASH not in out
    # One call, for every section at the op's own limit.
    assert len(wire.bodies) == 1
    sent = wire.bodies[0]
    assert (sent["org"], sent["namespace"]) == ("acme", "support")
    assert not {"sections", "limit"} & set(sent)


RUNNING = {
    "mode": "findings",
    "state": "ok",
    "next_due_at": "2027-01-16T07:59:00.000Z",
    "last_pass": {
        "run_id": "cur-1799999940",
        "started_at": "2027-01-15T07:59:00.000Z",
        "status": "completed",
        "outcome": "ok",
        "duration_ms": 1500,
        "mode": "findings",
        "counts": {"proposals": 3, "flagged": 2},
    },
}


def test_status_leads_with_the_state_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Whether the curator runs is what tells an admin how to read the findings: a
    report that opens with them, or leaves the state out, reads the same on a namespace
    whose passes stopped."""
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **RUNNING}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines() == [
        "curator: ok, mode findings; the next pass is due 2027-01-16T07:59:00.000Z",
        "last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; "
        "counted proposals 3, flagged 2",
        *REPORT,
    ]


@pytest.mark.parametrize(
    ("running", "lines"),
    [
        (
            {"mode": "off", "state": "off", "next_due_at": None, "last_pass": None},
            [
                "curator: off; no scheduled pass reads this namespace, "
                "and the findings are computed on every call"
            ],
        ),
        (
            {"mode": "findings", "state": "deployment_off", "next_due_at": None},
            [
                "curator: deployment_off, mode findings; "
                "an operator has not turned the curator on for this deployment"
            ],
        ),
        (
            {"mode": "findings", "state": "waiting", "next_due_at": "2027-01-15T08:00:00.000Z"},
            ["curator: waiting, mode findings; the first pass is due 2027-01-15T08:00:00.000Z"],
        ),
        (
            {
                "mode": "findings",
                "state": "overdue",
                "next_due_at": "2027-01-14T07:00:00.000Z",
                # A pass that never closed its row: no outcome, no time and no count.
                "last_pass": {
                    "run_id": "cur-1799827200",
                    "started_at": "2027-01-13T07:00:00.000Z",
                    "status": "active",
                    "outcome": "",
                    "duration_ms": 0,
                    "mode": "findings",
                    "counts": {},
                },
            },
            [
                "curator: overdue, mode findings; a pass was due 2027-01-14T07:00:00.000Z "
                "(the worker is behind or stopped)",
                "last pass: cur-1799827200, started 2027-01-13T07:00:00.000Z, active",
            ],
        ),
        (
            {
                "mode": "findings",
                "state": "failed",
                "next_due_at": "2027-01-16T07:59:00.000Z",
                "last_pass": {**RUNNING["last_pass"], "status": "failed", "outcome": "error"},
            },
            [
                "curator: failed, mode findings; the last pass failed, "
                "and the next is due 2027-01-16T07:59:00.000Z",
                "last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, failed (error), "
                "1500 ms; counted proposals 3, flagged 2",
            ],
        ),
        # A state a later server names: the code, with no words of this build's.
        (
            {"mode": "assist", "state": "paused", "next_due_at": None},
            ["curator: paused, mode assist"],
        ),
    ],
)
def test_each_state_has_its_line_and_a_last_pass_only_when_there_is_one(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    running: dict[str, Any],
    lines: list[str],
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **running}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines() == [*lines, *REPORT]


ASSIST = {
    **RUNNING,
    "mode": "assist",
    "last_pass": {
        **RUNNING["last_pass"],
        "mode": "assist",
        "model": "over_cap",
        "llm_calls": 2,
        "spend_usd": 0.00125,
    },
}
OPINIONS = {
    "items": [
        {
            "memory_id": "id-of-refund-window",
            "memory_key": "refund-window",
            "verdict": {"code": "fits", "title": "Fits the guide"},
            "reason": {"code": "in_scope", "title": "In the guide's scope"},
            "guide_revision": 3,
            "prompt_version": 1,
            # No field of an opinion holds the proposal's text or a model's sentence. One
            # that did would stay off the terminal.
            "value": "the text of refund-window",
        },
        {
            "memory_id": "id-of-lunch-order",
            "memory_key": "lunch-order",
            "verdict": {"code": "does_not_fit", "title": "Does not fit the guide"},
            "reason": {"code": "not_durable", "title": "Not a durable fact"},
            "guide_revision": 3,
            "prompt_version": 1,
        },
    ],
    "withheld": [],
    "unavailable": "",
}
ASSIST_HEAD = [
    "curator: ok, mode assist; the next pass is due 2027-01-16T07:59:00.000Z",
    "last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; "
    "counted proposals 3, flagged 2",
    "model: over_cap; the curator's share of the namespace's daily cost cap is spent; "
    "2 calls, $0.0013",
    REPORT[0],
]
SERVED = [
    "opinions: 2",
    "  Fits the guide (In the guide's scope): refund-window",
    "  Does not fit the guide (Not a durable fact): lunch-order",
]


def test_an_assist_pass_prints_its_model_line_and_one_line_per_opinion(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the report leaves out how the model work ended or what it cost, when
    an opinion is printed without its reason or its key, or when a namespace with
    nothing withheld prints a line about it."""
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **ASSIST, "opinions": OPINIONS}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines() == [*ASSIST_HEAD, *SERVED, *REPORT[1:]]
    assert "the text of" not in out


def _entry(key: str, reason: str, title: str = "") -> dict[str, str]:
    """A withheld entry as `curator.status` lists it; a server that sends no title for
    a code sends ""."""
    return {"memory_id": f"id-of-{key}", "memory_key": key, "reason": reason, "title": title}


def test_status_prints_the_withheld_count_and_lines(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a withheld opinion has no line, which reads as a proposal no model was
    asked about, when the count is the cut list's length, when a cut list does not say
    how many of the total it shows, or when a line carries a verdict."""
    withheld = [
        _entry("standup-time", "proposal_changed", "Text changed since opinion"),
        _entry("pager-rota", "evidence_changed", "Guide changed since opinion"),
        # A code this build has no words for is printed as the server sent it.
        _entry("on-call", "prompt_changed"),
    ]
    answer = {
        **ANSWER,
        **ASSIST,
        "proposals": {**ANSWER["proposals"], "with_opinion": 2, "opinion_withheld": 5},
        "opinions": {**OPINIONS, "withheld": withheld},
    }
    _wired(monkeypatch, tmp_path, _Wire(answer))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    lines = [
        "  Text changed since opinion: standup-time",
        "  Guide changed since opinion: pager-rota",
        "  prompt_changed: on-call",
    ]
    assert out.splitlines() == [
        *ASSIST_HEAD,
        *SERVED,
        "needs a new opinion: 5",
        "  showing the first 3 of 5; --limit N lists up to 50 a section",
        *lines,
        *REPORT[1:],
    ]

    # Every entry is listed: the count stands alone. With no served verdict the
    # withheld lines are the section.
    answer["proposals"] = {**ANSWER["proposals"], "opinion_withheld": 3}
    answer["opinions"] = {"items": [], "withheld": withheld, "unavailable": ""}
    _, out, _ = _status(capsys, prog="python -m loom")
    assert out.splitlines() == [*ASSIST_HEAD, "needs a new opinion: 3", *lines, *REPORT[1:]]

    # An answer without the count: the entries listed are counted.
    answer["proposals"] = ANSWER["proposals"]
    _, out, _ = _status(capsys, prog="python -m loom")
    assert out.splitlines() == [*ASSIST_HEAD, "needs a new opinion: 3", *lines, *REPORT[1:]]


def test_an_older_replicas_earlier_guide_item_prints_as_withheld(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A server one release behind serves an opinion given under an earlier revision of
    the guide in `items`, marked `earlier_guide`, with no `withheld` list and no count.
    Fails when its verdict is printed: it answers a guide the namespace no longer has."""
    first, second = OPINIONS["items"]
    older = {
        "items": [{**first, "earlier_guide": False}, {**second, "earlier_guide": True}],
        "unavailable": "",
    }
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **ASSIST, "opinions": older}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines() == [
        *ASSIST_HEAD,
        "opinions: 1",
        SERVED[1],
        "needs a new opinion: 1",
        "  Guide changed since opinion: lunch-order",
        *REPORT[1:],
    ]
    assert "Does not fit" not in out


@pytest.mark.parametrize(
    ("answer", "absent"),
    [
        # A pass in a mode that calls no model has no model work to report.
        ({**RUNNING, "last_pass": {**RUNNING["last_pass"], "model": "not_called"}}, "model:"),
        # A namespace with no opinion has no opinions line, and its hint is unchanged.
        ({**ASSIST, "opinions": {"items": [], "unavailable": ""}}, "opinions"),
    ],
)
def test_no_model_line_for_a_findings_pass_and_no_opinions_line_without_one(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    answer: dict[str, Any],
    absent: str,
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **answer}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert absent not in out
    assert out.splitlines()[-len(REPORT) :] == REPORT


def test_opinions_that_were_not_computed_say_why_and_a_later_model_code_is_printed_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    later = {**ASSIST, "last_pass": {**ASSIST["last_pass"], "model": "queued"}}
    opinions = {"items": [], "unavailable": "too_large"}
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **later, "opinions": opinions}))
    _, out, _ = _status(capsys, prog="python -m loom")
    lines = out.splitlines()
    assert lines[2] == "model: queued; 2 calls, $0.0013"
    assert lines[4] == "opinions: not computed (too_large)"


QUESTIONS = [
    {"code": "draftable", "title": "A shared document could answer it", "count": 1},
    {"code": "no_evidence", "title": "No shared document has a passage on it", "count": 2},
    # A code a later server names, sent without a title, is printed alone.
    {"code": "held", "count": 4},
]


def test_a_pass_that_decided_questions_prints_them_with_the_servers_titles(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the report leaves out how many repeated questions a shared document
    could answer, prints a count without the server's words for its code, or prints a
    line for a pass that decided no question."""
    asked = {**ASSIST, "last_pass": {**ASSIST["last_pass"], "questions": QUESTIONS}}
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **asked}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines()[2:4] == [
        "model: over_cap; the curator's share of the namespace's daily cost cap is spent; "
        "2 calls, $0.0013",
        "questions: 1 draftable (A shared document could answer it), "
        "2 no_evidence (No shared document has a passage on it), 4 held",
    ]
    assert out.splitlines()[4:] == REPORT


@pytest.mark.parametrize(
    "last",
    [
        # A pass that decided no question, and a server that sends no such counts.
        {**ASSIST["last_pass"], "questions": []},
        ASSIST["last_pass"],
    ],
)
def test_no_questions_line_for_a_pass_that_decided_none(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    last: dict[str, Any],
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **ASSIST, "last_pass": last}))
    _, out, _ = _status(capsys, prog="python -m loom")
    assert "questions:" not in out and out.splitlines()[3:] == REPORT


# The words the server sends for a namespace with a mirrored source; the command prints
# what it is sent.
NOTE = "Searches that read the mirrored source are not counted. Only memory.search is."
OLDER = {"code": "older_misses", "title": "Asked before the mirror rule", "count": 2}


def _mirrored_lines(answer: dict[str, Any]) -> list[str]:
    """The lines the command prints between the last pass's lines and the budget's."""
    lines = cli_curator.render(answer, "loom curator status", "support").split("\n")
    return [line for line in lines if not line.startswith(("curator:", "last pass:", "model:"))]


def test_a_mirrored_namespace_prints_the_note_and_the_waiting_line() -> None:
    """Fails when an admin of a namespace with a mirrored source is not told which
    searches count, when the note is the command's own words, when the waiting line is
    missing, printed at 0 or miscounted, or when either line is printed outside
    `assist` mode or for a namespace without a mirrored source."""
    waiting = {**ASSIST["last_pass"], "questions": [QUESTIONS[0], OLDER]}
    mirrored = {**ASSIST, "mirrored_source": True, "mirrored_source_note": NOTE}
    assert _mirrored_lines({**mirrored, "last_pass": waiting}) == [
        "questions: 1 draftable (A shared document could answer it), "
        "2 older_misses (Asked before the mirror rule)",
        NOTE,
        "Waiting for 2 questions recorded before this rule to expire.",
    ]
    one = {**waiting, "questions": [{**OLDER, "count": 1}]}
    assert _mirrored_lines({**mirrored, "last_pass": one})[1:] == [
        NOTE,
        "Waiting for 1 question recorded before this rule to expire.",
    ]
    # No question waits: the note alone, also for a namespace with no pass yet.
    for last in ({**waiting, "questions": [{**OLDER, "count": 0}]}, ASSIST["last_pass"], None):
        printed = _mirrored_lines({**mirrored, "last_pass": last})
        assert [line for line in printed if not line.startswith("questions:")] == [NOTE], last
    # Neither line outside `assist`, without a mirrored source, or with no note sent.
    for other in (
        {**mirrored, "mode": "findings"},
        {**mirrored, "mirrored_source": False, "mirrored_source_note": ""},
        {**mirrored, "mirrored_source_note": ""},
        ASSIST,
    ):
        printed = "\n".join(_mirrored_lines({**other, "last_pass": waiting}))
        assert NOTE not in printed and "Waiting for" not in printed, other
    # A note is the server's text: a control character in it stays on its line.
    broken = {**mirrored, "mirrored_source_note": "one\ntwo", "last_pass": ASSIST["last_pass"]}
    assert _mirrored_lines(broken) == ["one\\ntwo"]


def _need(code: str, needed_for: str, changed_by: str, met: bool) -> dict[str, Any]:
    return {
        "code": code,
        "title": f"Title of {code}",
        "needed_for": needed_for,
        "met": met,
        "changed_by": changed_by,
    }


SETUP = [
    _need("deployment_on", "pass", "operator", False),
    _need("mode", "pass", "namespace_admin", True),
    _need("model_on", "opinions", "org_admin", False),
    _need("guide", "opinions", "namespace_admin", False),
    _need("capture_on", "drafts", "namespace_admin", False),
    # A prerequisite and a role a later server names are printed by their codes.
    _need("digest_on", "digest", "reviewer", False),
]
BUDGET = {
    "cap_usd": 5.0,
    "spent_24h_usd": 0.75,
    "curator_cap_usd": 1.25,
    "curator_spent_24h_usd": 0.00125,
    "unavailable": "",
}


def test_status_prints_what_is_not_met_after_the_state_and_the_budget_after_the_last_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a met prerequisite is printed, when an unmet one is printed without who
    can change it, or when the budget line leaves out the curator's share."""
    answer = {**ANSWER, **ASSIST, "setup": SETUP, "budget": BUDGET}
    _wired(monkeypatch, tmp_path, _Wire(answer))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines()[:8] == [
        "curator: ok, mode assist; the next pass is due 2027-01-16T07:59:00.000Z",
        "not met: Title of deployment_on (needed for a pass; an operator can change it)",
        "not met: Title of model_on (needed for model opinions; an org admin can change it)",
        "not met: Title of guide (needed for model opinions; a namespace admin can change it)",
        "not met: Title of capture_on (needed for a draftable question; "
        "a namespace admin can change it)",
        "not met: Title of digest_on (needed for digest; reviewer can change it)",
        "last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; "
        "counted proposals 3, flagged 2",
        "model: over_cap; the curator's share of the namespace's daily cost cap is spent; "
        "2 calls, $0.0013",
    ]
    assert out.splitlines()[8] == (
        "budget: the curator spent $0.0013 of its $1.2500 share over the current hour and "
        "the 24 before it; the namespace $0.7500 of its $5.0000 daily cost cap"
    )
    assert out.splitlines()[9:] == REPORT


@pytest.mark.parametrize(
    ("answer", "lines"),
    [
        # In a mode that asks no model, what the opinions need is not asked for, and
        # the curator spends nothing: only what a pass needs is printed.
        (
            {**RUNNING, "setup": SETUP, "budget": BUDGET},
            ["not met: Title of deployment_on (needed for a pass; an operator can change it)"],
        ),
        # Every prerequisite met: no line.
        ({**RUNNING, "setup": [{**entry, "met": True} for entry in SETUP]}, []),
        # A namespace whose mode is off asks for no pass: nothing it needs is unmet.
        ({"mode": "off", "state": "off", "next_due_at": None, "setup": SETUP}, []),
        # A server that lists none.
        (RUNNING, []),
        # A namespace with no cap, and a budget that could not be read.
        (
            {**ASSIST, "last_pass": None, "budget": {**BUDGET, "cap_usd": 0, "curator_cap_usd": 0}},
            [
                "budget: the curator spent $0.0013 of the namespace's $0.7500 over the "
                "current hour and the 24 before it; the namespace has no daily cost cap"
            ],
        ),
        (
            {**ASSIST, "last_pass": None, "budget": {"unavailable": "unreadable"}},
            ["budget: not computed (unreadable)"],
        ),
    ],
)
def test_the_setup_and_budget_lines_follow_the_mode(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    answer: dict[str, Any],
    lines: list[str],
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **answer}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    printed = [line for line in out.splitlines() if line.startswith(("not met:", "budget:"))]
    assert printed == lines


def test_json_prints_the_operations_answer(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    code, out, err = _status(capsys, "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == ANSWER
    assert json.loads(out)["flagged"]["items"][0]["apply"]["args"]["if_match_sha256"] == HASH


def test_the_hint_names_the_command_as_it_was_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    _, out, _ = _status(capsys, prog="loom")
    assert out.rstrip("\n").split("\n")[-1] == (
        "`loom curator status --namespace support --json` prints each write's arguments."
    )


def test_an_empty_namespace_prints_its_zeros_and_no_hint(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = {
        "proposals": {**ANSWER["proposals"], "pending": 0, "oldest_days": 0, "filed_7d": 0}
        | {"decided_7d": 0},
        "flagged": {"items": [], "unavailable": ""},
        "stale": {"items": [], "unavailable": ""},
    }
    _wired(monkeypatch, tmp_path, _Wire(empty))
    code, out, _ = _status(capsys)
    assert code == 0 and out.split("\n") == [
        "proposals: 0 pending, oldest 0 days; 0 filed and 0 decided in the last 7 days",
        "flagged: 0",
        "stale: 0",
        "",
    ]


def test_a_section_that_was_not_computed_says_why_and_the_rest_is_printed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    answer = {
        "proposals": {**ANSWER["proposals"], "over_scan_cap": True},
        "flagged": {"items": [], "unavailable": "too_large"},
        "stale": ANSWER["stale"],
    }
    _wired(monkeypatch, tmp_path, _Wire(answer))
    code, out, _ = _status(capsys)
    assert code == 0 and out.split("\n")[:5] == [
        REPORT[0],
        "  more are pending than memory.proposals lists at once",
        "flagged: not computed (too_large)",
        "stale: 2",
        REPORT[5],
    ]


def test_the_citing_cut_is_printed_under_the_stale_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a `stale` section that lists no fact for its cited document prints
    as a whole list, when the line is not directly under the section's, or when a
    finding prints without the server's title."""
    gone = _item("returns-window", "source_gone", "Source document gone", ref="document:kb/returns")
    changed = _item("sla", "source_changed", "Source document changed", ref="document:kb/sla")
    wire = _wired(monkeypatch, tmp_path, _Wire({}))
    for said in ("too_large", "unavailable"):
        wire.reply = {"stale": {"items": [changed], "unavailable": "", "citing_unavailable": said}}
        code, out, _ = _status(capsys)
        assert code == 0 and out.split("\n")[:3] == [
            "stale: 1",
            f"  facts that cite a document: not computed ({said})",
            "  Source document changed: sla (document:kb/sla)  fix with memory.update_by_id",
        ]
    # Judged, or from a server that sends no such field: the findings follow the count.
    for section in ({"citing_unavailable": ""}, {}):
        wire.reply = {"stale": {"items": [gone, changed], "unavailable": "", **section}}
        code, out, _ = _status(capsys)
        assert code == 0 and out.split("\n")[:3] == [
            "stale: 2",
            "  Source document gone: returns-window (document:kb/returns)  fix with memory.update_by_id",
            "  Source document changed: sla (document:kb/sla)  fix with memory.update_by_id",
        ]
        assert "not computed" not in out


def test_a_section_the_answer_leaves_out_has_no_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({"proposals": None, "flagged": None, "stale": None}))
    assert _status(capsys) == (0, "\n", "")


# ---------------------------------------------------------------- the stewardship lines

STEWARDSHIP = {
    # As the server sends it: in no order, with `current` among the states.
    "by_state": {"due": 1, "current": 12, "overdue": 3, "never_reviewed": 0},
    "nobody_to_act": 2,
    "reminder_inbox": "support-reviews",
    "inbox_ok": True,
    "last_reminder": {
        "task_id": "5f0c8a52-3d0e-4d0a-9a55-7f3c4d6f0b11",
        "week": "2026-W11",
        "status": "blocked",
        "created_at": "2026-03-09T00:05:07.123Z",
    },
    "unavailable": "",
}
TASK = STEWARDSHIP["last_reminder"]["task_id"]
LAST_REMINDER = f"  last reminder: 2026-W11, blocked, posted 2026-03-09T00:05:07.123Z, task {TASK}"
# The newest reminder with the commands that read and close it, as `python -m loom` runs.
REMINDER = [
    LAST_REMINDER,
    f"  read it with `python -m loom tasks show {TASK} --namespace support`",
    f"  close it with `python -m loom tasks dismiss {TASK} --namespace support --reason TEXT`",
]


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Wire:
    """One server for a test, whose reply the test sets before each run."""
    return _wired(monkeypatch, tmp_path, _Wire({}))


def _stewardship_lines(wire: _Wire, capsys: pytest.CaptureFixture[str], section: Any) -> list[str]:
    wire.reply = {"stewardship": section}
    code, out, err = _status(capsys)
    assert (code, err) == (0, "")
    return out.rstrip("\n").split("\n")


def test_status_prints_the_stewardship_counts_and_the_inbox(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the counts are not in the order of the states, `current` or a zero is
    printed, the inbox or the newest reminder is left out, or the section's lines are
    not the last of the report."""
    assert _stewardship_lines(wire, capsys, STEWARDSHIP) == [
        "stewardship: 3 overdue, 1 due, 2 with nobody to act",
        "reminders: inbox support-reviews",
        *REMINDER,
    ]
    # The states the command orders are the server's, less `current`; a state a later
    # server adds is printed after them, its underscores as spaces.
    from loom import cli_curator

    from server.memory.domain.stewardship import STATES

    assert cli_curator._WAITING_STATES == tuple(s for s in STATES if s != "current")
    later = {**STEWARDSHIP, "by_state": {"in_dispute": 4, "out_of_date": 1}, "nobody_to_act": 0}
    assert _stewardship_lines(wire, capsys, later)[0] == (
        "stewardship: 1 out of date, 4 in dispute"
    )
    wire.reply = {**ANSWER, "stewardship": STEWARDSHIP}
    _, out, _ = _status(capsys, "--org", "acme")
    assert out.rstrip("\n").split("\n") == [
        *REPORT[:-1],
        "stewardship: 3 overdue, 1 due, 2 with nobody to act",
        "reminders: inbox support-reviews",
        REMINDER[0],
        *_with_org(*REMINDER[1:]),
        REPORT_ORG[-1],
    ]
    # An inbox name is its writer's text: a line break in it stays on its line.
    broken = {**STEWARDSHIP, "reminder_inbox": "support\nreminders: off", "last_reminder": None}
    assert _stewardship_lines(wire, capsys, broken)[1:] == [
        "reminders: inbox support\\nreminders: off"
    ]
    # `--json` prints the section as the op answers it.
    wire.reply = {"stewardship": STEWARDSHIP}
    _, out, _ = _status(capsys, "--json")
    assert json.loads(out) == {"stewardship": STEWARDSHIP}


def test_status_says_reminders_are_off(wire: _Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when a namespace with nothing under stewardship and no inbox prints a
    count, or says nothing about its reminders."""
    empty = {
        "by_state": {},
        "nobody_to_act": 0,
        "reminder_inbox": "",
        "inbox_ok": False,
        "last_reminder": None,
        "unavailable": "",
    }
    assert _stewardship_lines(wire, capsys, empty) == [
        "stewardship: nothing waits",
        "reminders: off",
    ]
    settled = {**empty, "by_state": {"current": 7}}
    assert _stewardship_lines(wire, capsys, settled)[0] == ("stewardship: nothing waits")


def test_status_says_the_inbox_is_not_the_namespaces(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an inbox the namespace no longer owns reads as one its reminders
    reach, or as reminders being off."""
    lost = {**STEWARDSHIP, "inbox_ok": False}
    assert _stewardship_lines(wire, capsys, lost) == [
        "stewardship: 3 overdue, 1 due, 2 with nobody to act",
        "reminders: not posted, the inbox is not this namespace's",
        # No command: the task is in an inbox this namespace does not own.
        LAST_REMINDER,
    ]


def test_status_prints_not_computed_for_the_section(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a section without counts prints zeros or "nothing waits", when
    `too_large` drops the reminder lines, or when `unreadable` prints one."""
    large = {**STEWARDSHIP, "by_state": {}, "nobody_to_act": 0, "unavailable": "too_large"}
    assert _stewardship_lines(wire, capsys, large) == [
        "stewardship: not computed (too_large)",
        "reminders: inbox support-reviews",
        *REMINDER,
    ]
    unread = {
        "by_state": {},
        "nobody_to_act": 0,
        "reminder_inbox": "",
        "inbox_ok": False,
        "last_reminder": None,
        "unavailable": "unreadable",
    }
    assert _stewardship_lines(wire, capsys, unread) == ["stewardship: not computed (unreadable)"]


def test_a_server_without_the_section_prints_no_line(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an answer of a server that does not send the section, or sends it
    null, prints a stewardship or a reminders line."""
    wire.reply = ANSWER
    _, out, _ = _status(capsys, "--org", "acme")
    assert out.split("\n") == [*REPORT_ORG, ""]
    assert "stewardship" not in out and "reminders" not in out
    assert _stewardship_lines(wire, capsys, None) == [""]


def _write(op: str, role: str, complete: bool) -> dict[str, Any]:
    return {
        "op": op,
        "via": "op",
        "args": {"org": "acme", "namespace": "support", "agent": "bot", "memory_key": "k"},
        "args_complete": complete,
        "required_role": role,
        "guard": "",
    }


SERVED_OFTEN = (
    "Served on 3 or more of the last 7 days, or to 3 or more readers in them; "
    "a pin stamps the fact with the person who pins it"
)
BREADTH_UNREAD = {
    "code": "breadth_unread",
    "title": "Facts read by many readers are not listed: the read record could not be counted",
}
PRIMER = {
    "guide_tokens": 240,
    "guide_budget_tokens": 200,
    "pinned": 3,
    "pinned_tokens": 620,
    "pinned_budget_tokens": 500,
    "over": True,
    "unavailable": "",
}
PINS: dict[str, Any] = {
    "primer": PRIMER,
    "pin": {
        "items": [
            _item(
                "deploy-checklist",
                "served_often",
                SERVED_OFTEN,
                count=5,
                readers=4,
                sessions=9,
                apply=_write("memory.pin", "writer", False),
            )
        ],
        "unavailable": "",
    },
    "unpin": {
        "items": [
            _item(
                "old-banner",
                "unused_pin",
                "Pinned, with no use labelled in 30 days",
                apply=_write("memory.unpin", "admin", True),
            ),
            _item(
                "holiday-hours",
                "over_budget_pin",
                "Among the least used pins while the pinned facts are over budget",
                count=1,
                apply=_write("memory.unpin", "admin", True),
            ),
        ],
        "unavailable": "",
    },
}


def test_status_prints_the_primer_and_one_line_per_pin_and_unpin_finding(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **PINS}))
    code, out, _ = _status(capsys)
    # After the first three sections, in the answer's order.
    assert code == 0 and out.split("\n")[len(REPORT) - 1 :] == [
        "primer: guide 240 of 200 tokens; 3 pinned, 620 of 500 tokens; over budget",
        "pin: 1",
        f"  {SERVED_OFTEN} (served on 5 of 7 days to 4 readers in 9 sessions): "
        "deploy-checklist  fix with memory.pin",
        "unpin: 2",
        "  Pinned, with no use labelled in 30 days: old-banner  fix with memory.unpin",
        "  Among the least used pins while the pinned facts are over budget (1): "
        "holiday-hours  fix with memory.unpin",
        REPORT[-1],
        "",
    ]
    for section in ("pin", "unpin"):
        for item in PINS[section]["items"]:
            assert item["value"] not in out and item["memory_id"] not in out


def _pin_lines(
    wire: _Wire, capsys: pytest.CaptureFixture[str], *items: dict[str, Any], **section: Any
) -> list[str]:
    """What the command prints for a `pin` section of `items`: its line, then theirs."""
    wire.reply = {"pin": {"items": list(items), "unavailable": "", **section}}
    code, out, _ = _status(capsys)
    assert code == 0
    # The last line says where the writes' arguments are; none follows an empty list.
    return out.split("\n")[: 1 + len(items)]


def _candidate(key: str, **counts: Any) -> dict[str, Any]:
    return _item(
        key, "served_often", SERVED_OFTEN, apply=_write("memory.pin", "writer", False), **counts
    )


def test_a_pin_candidate_prints_days_readers_and_sessions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a candidate's line prints a bare number, a reader count the answer
    did not make, a session count of 0, or a plural for one reader or one session."""
    wire = _wired(monkeypatch, tmp_path, _Wire({}))
    # A server one release behind sends no `readers` key at all.
    older = _candidate("from-an-older-server", count=4)
    assert "readers" not in older and "sessions" not in older
    lines = _pin_lines(
        wire,
        capsys,
        _candidate("both", count=5, readers=4, sessions=9),
        _candidate("no-session", count=1, readers=4, sessions=0),
        _candidate("not-counted", count=5, readers=None, sessions=None),
        _candidate("one-of-each", count=0, readers=1, sessions=1),
        older,
    )
    said = [line.split("(", 1)[1].split(")", 1)[0] for line in lines[1:]]
    assert lines[0] == "pin: 5"
    assert said == [
        "served on 5 of 7 days to 4 readers in 9 sessions",
        "served on 1 of 7 days to 4 readers",
        "served on 5 of 7 days",
        "served on 0 of 7 days to 1 reader in 1 session",
        "served on 4 of 7 days",
    ]
    assert lines[1] == (
        f"  {SERVED_OFTEN} (served on 5 of 7 days to 4 readers in 9 sessions): "
        "both  fix with memory.pin"
    )


def test_the_pin_line_says_when_breadth_was_not_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a section that leaves out the facts read by many readers prints a
    bare count, which reads as every candidate."""
    wire = _wired(monkeypatch, tmp_path, _Wire({}))
    items = [_candidate(key, count=3, readers=None, sessions=None) for key in ("a", "b")]
    assert _pin_lines(wire, capsys, *items, partial=BREADTH_UNREAD)[0] == (
        "pin: 2 (Facts read by many readers are not listed: the read record could not be counted)"
    )
    # A whole section, and one from a server that sends no `partial`, print the count.
    assert _pin_lines(wire, capsys, *items, partial=None)[0] == "pin: 2"
    assert _pin_lines(wire, capsys, *items)[0] == "pin: 2"


def test_a_primer_within_its_budgets_and_pin_sections_not_computed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    answer = {
        "primer": {**PRIMER, "guide_tokens": 120, "pinned_tokens": 380, "over": False},
        "pin": {"items": [], "unavailable": ""},
        "unpin": {"items": [], "unavailable": "no_usage_labels"},
    }
    wire = _wired(monkeypatch, tmp_path, _Wire(answer))
    code, out, _ = _status(capsys)
    assert code == 0 and out.split("\n") == [
        "primer: guide 120 of 200 tokens; 3 pinned, 380 of 500 tokens",
        "pin: 0",
        "unpin: not computed (no_usage_labels)",
        "",
    ]
    # More pins than the section reads: the guide's figure is computed, and still printed.
    uncounted = {**PRIMER, "guide_tokens": 120, "pinned": 0, "pinned_tokens": 0}
    wire.reply = {"primer": {**uncounted, "unavailable": "too_large"}}
    assert _status(capsys) == (
        0,
        "primer: guide 120 of 200 tokens; pinned facts not computed (too_large); over budget\n",
        "",
    )


def test_a_key_with_a_line_break_stays_on_its_line_and_a_fact_with_no_write_says_so(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A key is its writer's text: a line break or an escape sequence in one would
    forge a line of the report or drive the terminal."""
    forged = _item("a\nstale: 0\x1b[2J", "source_changed", "Source document changed")
    answer = {"stale": {"items": [{**forged, "apply": None}], "unavailable": ""}}
    _wired(monkeypatch, tmp_path, _Wire(answer))
    code, out, _ = _status(capsys)
    assert code == 0 and out.split("\n")[:2] == [
        "stale: 1",
        "  Source document changed: a\\nstale: 0\\x1b[2J  no guarded write",
    ]
    assert "\x1b" not in out


def test_the_command_needs_a_namespace_and_a_refusal_is_said_without_the_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    refusal = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "curator.status needs admin"}}
    wire = _wired(monkeypatch, tmp_path, _Wire(refusal, status=403))
    with pytest.raises(SystemExit) as refused:
        cli.main(["curator", "status"])
    assert refused.value.code == 2 and wire.bodies == []
    capsys.readouterr()
    code, out, err = _status(capsys)
    assert (code, out) == (1, "")
    assert err.startswith("loom curator: ")
    assert "private-admin-bearer" not in err


# What `namespace.get` answers for a registered namespace: `loom curator mode` sends the
# owner and the tags back, and leaves every other setting to the stored row.
STORED_ROW: dict[str, Any] = {
    "found": True,
    "namespace": "support",
    "owner_email": "owner@example.com",
    "description": "what support knows",
    "tags": ["billing", "auto-registered"],
    "visibility": "public",
    "daily_cost_cap_usd": 5.0,
    "curator_mode": "off",
}
# Every field the command sends; the rest of a body is the SDK's identity fields.
SENT = ("org", "namespace", "owner_email", "tags", "curator_mode")


class _Registry:
    """A server that answers `namespace.get` with one row and keeps what each
    `namespace.register` sent. The answer of a register carries the keys of `noted`."""

    def __init__(self, row: dict[str, Any]) -> None:
        self.row = row
        self.noted: dict[str, Any] = {}
        self.calls: list[str] = []
        self.registered: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        self.calls.append(op)
        if op == "namespace.get":
            return httpx.Response(200, json=self.row)
        assert op == "namespace.register", op
        self.registered.append(json.loads(request.content))
        answer = {"registered": True, "namespace": "support", **self.noted}
        return httpx.Response(200, json=answer)


def _mode(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["curator", "mode", "--namespace", "support", "--org", "acme", *args])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _printed_row(out: str) -> tuple[dict[str, Any], str]:
    """The row the command printed, and the line it ends with."""
    body, _, last = out.rstrip("\n").rpartition("\n")
    return json.loads(body), last


@pytest.mark.parametrize("flags", [(), ("--dry-run",)])
def test_mode_prints_the_row_and_sends_nothing_without_apply(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    flags: tuple[str, ...],
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Registry(STORED_ROW))
    code, out, err = _mode(capsys, "findings", *flags)
    assert (code, err) == (0, "")
    row, last = _printed_row(out)
    assert row == {
        "org": "acme",
        "namespace": "support",
        "owner_email": "owner@example.com",
        "tags": ["billing", "auto-registered"],
        "curator_mode": "findings",
    }
    assert last == "dry run: nothing was sent; re-run with --apply to send it"
    # The row was read and nothing was written.
    assert wire.calls == ["namespace.get"]


@pytest.mark.parametrize("mode", ["findings", "assist"])
def test_mode_sends_the_stored_owner_and_tags_back(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    mode: str,
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Registry(STORED_ROW))
    code, out, err = _mode(capsys, mode, "--apply")
    assert (code, err) == (0, "")
    row, last = _printed_row(out)
    assert last == f"sent: the curator mode is {mode}"
    assert row["curator_mode"] == mode
    assert wire.calls == ["namespace.get", "namespace.register"]
    (sent,) = wire.registered
    # What was sent is the row that was printed: the stored owner and tags, and the mode.
    assert {k: sent[k] for k in SENT} == row
    assert (sent["owner_email"], sent["tags"]) == (STORED_ROW["owner_email"], STORED_ROW["tags"])
    # No other setting of the stored row is sent, so the server keeps each one.
    assert not {"description", "visibility", "daily_cost_cap_usd", "kind", "active"} & set(sent)


def test_mode_prints_the_notes_of_the_write(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the answer of the register is dropped, so what it says the server did
    not apply or could not read is not printed; when the notes change what is printed on
    standard output; when the notes of the read, which is not printed, are printed; or
    when a dry run, which sends nothing, prints a note."""
    wire = _wired(monkeypatch, tmp_path, _Registry(STORED_ROW))
    plain = _mode(capsys, "assist", "--apply")
    wire.row = {**STORED_ROW, "degraded": ["the read"]}
    wire.noted = NOTED
    assert _mode(capsys, "assist", "--apply") == (0, plain[1], NOTES)
    code, _, err = _mode(capsys, "assist")
    assert (code, err) == (0, "")
    assert len(wire.registered) == 2


def test_mode_exits_1_when_the_server_did_not_apply_the_mode(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a server that answers 200 and names `curator_mode` among the fields it
    did not apply is reported as a success: the command would say the mode was set on a
    namespace whose mode did not change. The `sent:` line stays: it says what was sent."""
    wire = _wired(monkeypatch, tmp_path, _Registry(STORED_ROW))
    wire.noted = {"ignored_args": ["curator_mode"]}
    code, out, err = _mode(capsys, "assist", "--apply")
    assert (code, err) == (1, "not applied by the server: curator_mode\n")
    assert _printed_row(out)[1] == "sent: the curator mode is assist"


def test_mode_refuses_a_word_outside_the_set_and_a_namespace_with_no_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Registry({"found": False, "namespace": "support"}))
    with pytest.raises(SystemExit) as refused:
        cli.main(["curator", "mode", "--namespace", "support", "everything", "--apply"])
    assert refused.value.code == 2
    with pytest.raises(SystemExit):
        cli.main(["curator", "mode", "--namespace", "support", "off", "--apply", "--dry-run"])
    capsys.readouterr()
    code, out, err = _mode(capsys, "findings", "--apply")
    assert (code, out) == (1, "")
    assert err == "loom curator: namespace 'support' is not registered\n"
    assert wire.calls == ["namespace.get"]


def test_the_mode_help_names_questions_and_documents_among_what_assist_sends(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when `loom curator mode --help` says less of what `assist` sends than the
    pass sends: an admin who sets the mode from the terminal would consent to the guide
    and the proposals alone. The field's description and the dashboard's control list
    the same six items after the same sentence."""
    from server.identity.api.models import NamespaceRegisterInput
    from server.memory.domain import curator as codes

    with pytest.raises(SystemExit) as shown:
        cli.main(["curator", "mode", "--help"])
    assert shown.value.code == 0
    said = " ".join(capsys.readouterr().out.split())
    assert codes.MODEL_SCOPE in said
    listed = said[said.index(codes.MODEL_SCOPE) :]
    items = (
        "the namespace's guide;",
        "the text of each pending proposal of its shared scope that is not marked `high`, "
        "cut to 2,000 characters;",
        "the questions people keep asking that no search answered;",
        "the text of open missing-knowledge reports, cut to 600 characters;",
        "the passages of its shared documents that answer them;",
        "each reported fact of its shared scope that is not marked `high`, with the words "
        "of the report about it and the passages of its shared documents on the subject.",
    )
    places = [listed.index(item) for item in items]
    assert places == sorted(places)
    assert "waits in the review queue until a namespace admin accepts it" in said
    assert "changes nothing until a person accepts it" in said

    described = NamespaceRegisterInput.model_fields["curator_mode"].description or ""
    control = (
        Path(__file__).resolve().parents[2] / "frontend/src/flows/NamespaceCuratorControl.tsx"
    ).read_text(encoding="utf-8")
    for sent in (
        "the questions people keep asking that no search answered",
        "the text of open missing-knowledge reports, cut to 600 characters",
        "passages of its shared documents that answer them",
    ):
        assert sent in described and sent in control, sent
    assert f"{codes.MODEL_SCOPE}: {codes.ASSIST_SENDS}." in described


DRAFTED = {
    "open": 2,
    "cap": 20,
    "items": [
        {
            "candidate_id": "0b7c6a1e-6c1f-4a55-9f0e-2f4f3a1d9c10",
            "memory_key": "curator/gap/3f9a1c20b7d4",
            "content_sha256": HASH,
            "question": "what is the refund window for annual plans",
            "question_state": "current",
            "source_uri": "kb://refunds.md",
            "revision": 3,
            "source_actor": "human:dana",
            "source_class": "human",
            "source_ingested_at": "2027-01-10T09:00:00.000Z",
            "run_id": "cur-1799999940",
            "evidence": {
                "verdict": "found",
                "reason": "",
                "passage": "The refund window for annual plans is thirty days.",
                "quote_spans": [[4, 17]],
            },
            # No field of the answer holds the draft's text. One that did would stay
            # off the terminal: the report prints the fields it names and nothing else.
            "value": "An annual plan is refunded within thirty days.",
        },
        {
            "candidate_id": "5d2e8f44-1b7a-4c0d-8a3e-7e6b9c2d1f08",
            "memory_key": "curator/gap/a81c\n04e2f6b9",
            "content_sha256": "cd" * 32,
            "question": None,
            "question_state": "expired",
            "source_uri": "kb://pricing.md",
            "revision": 7,
            "source_actor": "",
            "source_class": "",
            "source_ingested_at": None,
            "run_id": "cur-1799999940",
            "evidence": {
                "verdict": "unchecked",
                "reason": "superseded",
                "passage": "",
                "quote_spans": [],
            },
        },
    ],
    "unavailable": "",
}
DRAFT_IDS = [item["candidate_id"] for item in DRAFTED["items"]]
DRAFT_LINES = [
    f"  {DRAFT_IDS[0]}  curator/gap/3f9a1c20b7d4: question current, evidence found",
    # A key is its writer's text: a line break in it is shown escaped.
    f"  {DRAFT_IDS[1]}  curator/gap/a81c\\n04e2f6b9: question expired, "
    "evidence unchecked (superseded)",
]
# The commands that read the drafts, as `python -m loom` runs.
_DRAFT_SCOPE = "--namespace support --source-kind curator_draft"
DRAFT_POINTER = [
    f"  read one with `python -m loom learnings show ID {_DRAFT_SCOPE}`",
    f"  list them with `python -m loom learnings list {_DRAFT_SCOPE}`",
]


def test_a_draft_line_names_its_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the line of a draft that answers a missing-knowledge report prints a
    question state, which says nothing of a report, or leaves out the report's id, the
    one handle a reviewer at a terminal has to read the report."""
    answers = {
        **DRAFTED["items"][0],
        "memory_key": "curator/report/7c1d0a9e44b2",
        "question": None,
        "report_id": "rep-7c1d\n",
    }
    drafts = {**DRAFTED, "items": [answers, DRAFTED["items"][1]]}
    _wired(monkeypatch, tmp_path, _Wire({"drafts": drafts}))
    code, out, err = _status(capsys, "--org", "acme")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "drafts: 2 of 20 waiting for review",
        # Every served string is printed through `_line`: a line break in the id is shown
        # escaped.
        f"  {DRAFT_IDS[0]}  curator/report/7c1d0a9e44b2: report rep-7c1d\\n, evidence found",
        DRAFT_LINES[1],
        *_with_org(*DRAFT_POINTER),
        "",
    ]


def test_a_repeated_question_prerequisite_is_said_in_words(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the prerequisites that only a draft from a repeated question needs print
    their `needed_for` code: a report's draft needs neither, and the line is what tells an
    operator so."""
    setup = [
        {
            "code": "gaps_on",
            "title": "Title of gaps_on",
            "needed_for": "repeated_questions",
            "met": False,
            "changed_by": "operator",
        }
    ]
    _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **ASSIST, "setup": setup}))
    code, out, _ = _status(capsys)
    assert code == 0
    assert (
        "not met: Title of gaps_on (needed for a draft from a repeated question; "
        "an operator can change it)"
    ) in out.splitlines()


def test_a_draft_value_is_printed_only_as_json(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plain output carries a draft's value, its question, a passage,
    the document's address or its writer, when a draft has no line, or when `--json`
    leaves the passage out."""
    wire = _wired(monkeypatch, tmp_path, _Wire({"drafts": DRAFTED}))
    code, out, err = _status(capsys, "--org", "acme")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "drafts: 2 of 20 waiting for review",
        *DRAFT_LINES,
        *_with_org(*DRAFT_POINTER),
        "",
    ]
    first = DRAFTED["items"][0]
    for private in (
        first["value"],
        first["question"],
        first["evidence"]["passage"],
        "thirty days",
        first["source_uri"],
        first["source_actor"],
        HASH,
    ):
        assert private not in out

    code, out, err = _status(capsys, "--org", "acme", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"drafts": DRAFTED}

    # No draft waits: no line. A section that was not computed says so.
    wire.reply = {"drafts": {"open": 0, "cap": 20, "items": [], "unavailable": ""}}
    assert _status(capsys, "--org", "acme")[1] == "\n"
    wire.reply = {"drafts": {"open": 0, "cap": 20, "items": [], "unavailable": "unreadable"}}
    assert _status(capsys, "--org", "acme")[1] == "drafts: not computed (unreadable)\n"
    assert len(wire.bodies) == 4


# ---------------------------------------------------------------- the open reports

REPORTS: dict[str, Any] = {
    "missing": 4,
    "incorrect": 2,
    "outdated": 1,
    "oldest_at": "2026-03-01T08:00:00.000Z",
    "documents": [{"source_uri": "kb://handbook/returns.md", "count": 3, "ref": "rep-7"}],
    "not_listed": 3,
    "unavailable": "",
}
# Twelve days and seven hours after the oldest report was filed.
CLOCK = datetime(2026, 3, 13, 15, 0, tzinfo=UTC)
REPORTED = _item(
    "refund-window", "problem_reported", "Reported incorrect or outdated", count=2, ref="rep-9"
)


def _report_lines(flagged: dict[str, Any]) -> list[str]:
    """The lines the command prints for a `flagged` section at CLOCK."""
    printed = cli_curator.render({"flagged": flagged}, "loom curator status", "support", now=CLOCK)
    return printed.split("\n")


def test_status_prints_reported_lines_and_open_counts() -> None:
    """Fails when a reported fact's line lacks its report's id, when a reported document
    has no line, when the counts are not in the order incorrect, outdated, missing
    knowledge, when the oldest report's age is not counted in whole days to the clock
    given, or when the items that are not listed are not said."""
    harmed = _item("retry-policy", "harm_reported", "Reported harmful", count=4)
    flagged = {"items": [REPORTED, harmed], "unavailable": "", "reports": REPORTS}
    assert _report_lines(flagged) == [
        "flagged: 2",
        "  Reported incorrect or outdated (2): refund-window (report rep-9)"
        "  fix with memory.update_by_id",
        "  Reported harmful (4): retry-policy  fix with memory.update_by_id",
        "  Reported document (3): kb://handbook/returns.md (report rep-7)",
        "reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days",
        "reports: 3 reported items are not listed",
        "`loom curator status --namespace support --json` prints each write's arguments.",
    ]
    one = {**REPORTS, "not_listed": 1, "oldest_at": None, "documents": []}
    assert _report_lines({"items": [], "unavailable": "", "reports": one}) == [
        "flagged: 0",
        "reports: 2 incorrect, 1 outdated, 4 missing knowledge",
        "reports: 1 reported item is not listed",
    ]
    # An address is its writer's text: a line break in it is shown escaped.
    broken = {**REPORTS, "documents": [{"source_uri": "kb://a\nb", "count": 1, "ref": "rep-1"}]}
    lines = _report_lines({"items": [], "unavailable": "", "reports": broken})
    assert lines[1] == "  Reported document (1): kb://a\\nb (report rep-1)"


def _corrected(**link: Any) -> dict[str, Any]:
    """REPORTED with the newest correction on its report, as the server sends it."""
    stored = {"state": "closed", "result": "", "plan_state": "", "by_curator": True}
    return {**REPORTED, "correction": {"correction_id": "cor-41", **stored, **link}}


def test_a_prepared_correction_is_printed_on_its_row() -> None:
    """Fails when a reported fact's line lacks its correction's id, when the word after
    it is not the plan's state, else how the correction ended, else its state, or when
    a fact with no correction, a null one or one from a server that sends none prints
    the word."""
    row = (
        "  Reported incorrect or outdated (2): refund-window (report rep-9)"
        "  fix with memory.update_by_id"
    )
    for link, said in (
        ({"result": "awaiting_review", "plan_state": "awaiting_review"}, "awaiting_review"),
        ({"result": "awaiting_review", "plan_state": "stale"}, "stale"),
        ({"result": "evidence_unavailable"}, "evidence_unavailable"),
        ({"state": "open"}, "open"),
        ({"state": "cancelled"}, "cancelled"),
    ):
        flagged = {"items": [_corrected(**link)], "unavailable": ""}
        assert _report_lines(flagged)[1] == f"{row}  correction cor-41 ({said})", link
    harmed = _item("retry-policy", "harm_reported", "Reported harmful", count=4)
    for none in (REPORTED, {**REPORTED, "correction": None}, {**harmed, "correction": None}):
        (line,) = _report_lines({"items": [none], "unavailable": ""})[1:2]
        assert "correction" not in line, line
    # An id is another writer's text: a line break in it is shown escaped.
    broken = {"items": [_corrected(correction_id="cor\n41", state="open")], "unavailable": ""}
    assert _report_lines(broken)[1].endswith("  correction cor\\n41 (open)")


def test_unread_corrections_are_said() -> None:
    """Fails when a flagged section whose corrections could not be read prints no line
    that says so, prints it for a section whose corrections were read, or prints it
    under another section."""
    unread = {"items": [REPORTED], "unavailable": "", "corrections_unavailable": True}
    assert _report_lines(unread)[:3] == [
        "flagged: 1",
        "  prepared corrections: not read",
        "  Reported incorrect or outdated (2): refund-window (report rep-9)"
        "  fix with memory.update_by_id",
    ]
    for read in ({"corrections_unavailable": False}, {}):
        lines = _report_lines({"items": [REPORTED], "unavailable": "", **read})
        assert not any("prepared corrections" in line for line in lines), lines
    stale = cli_curator.render(
        {"stale": {"items": [], "unavailable": "", "corrections_unavailable": True}},
        "loom curator status",
        "support",
    )
    assert stale == "stale: 0"


CORRECTIONS = [
    {"code": "prepared", "title": "A correction was prepared", "count": 2},
    {"code": "evidence_unavailable", "title": "No shared document covers the fact", "count": 1},
    # A code a later server names, sent without a title, is printed as it is.
    {"code": "held", "count": 4},
]


def test_the_last_pass_prints_its_correction_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the report leaves out how many reported facts the pass ended each
    way, prints them out of the order sent or without the server's words, or prints a
    line for a pass that took up no reported fact or a server that sends no counts."""
    asked = {**ASSIST, "last_pass": {**ASSIST["last_pass"], "corrections": CORRECTIONS}}
    wire = _wired(monkeypatch, tmp_path, _Wire({**ANSWER, **asked}))
    code, out, _ = _status(capsys, prog="python -m loom")
    assert code == 0
    assert out.splitlines()[3] == (
        "corrections: 2 A correction was prepared, 1 No shared document covers the fact, 4 held"
    )
    assert out.splitlines()[4:] == REPORT
    for last in ({**ASSIST["last_pass"], "corrections": []}, ASSIST["last_pass"]):
        wire.reply = {**ANSWER, **ASSIST, "last_pass": last}
        _, out, _ = _status(capsys, prog="python -m loom")
        assert "corrections:" not in out and out.splitlines()[3:] == REPORT


@pytest.mark.parametrize("code", ["unreadable", "a_later_code"])
def test_status_says_the_reports_were_not_read_and_prints_no_zero(code: str) -> None:
    """Fails when reports that were not read, or a code this build has no words for,
    print a count: a zero would read as no open report."""
    unread = {
        "missing": 0,
        "incorrect": 0,
        "outdated": 0,
        "oldest_at": None,
        "documents": [],
        "not_listed": 0,
        "unavailable": code,
    }
    harmed = _item("retry-policy", "harm_reported", "Reported harmful", count=4)
    lines = _report_lines({"items": [harmed], "unavailable": "", "reports": unread})
    assert lines[:3] == [
        "flagged: 1",
        "  Reported harmful (4): retry-policy  fix with memory.update_by_id",
        f"reports: not computed ({code})",
    ]
    assert not any(c.isdigit() for c in lines[2])


def test_status_keeps_the_counts_when_there_are_too_many_reported_items() -> None:
    """Fails when the counts by kind are dropped for a namespace with more reported
    items than the server lists, when the line does not say so, or when the reports are
    not printed under a flagged section that was not computed itself."""
    many = {**REPORTS, "documents": [], "not_listed": 0, "unavailable": "too_large"}
    counted = (
        "reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days; "
        "too many reported items to list"
    )
    assert _report_lines({"items": [], "unavailable": "", "reports": many}) == [
        "flagged: 0",
        counted,
    ]
    assert _report_lines({"items": [], "unavailable": "too_large", "reports": many}) == [
        "flagged: not computed (too_large)",
        counted,
    ]
    assert _report_lines({"items": [], "unavailable": "too_large", "reports": REPORTS})[1:] == [
        "  Reported document (3): kb://handbook/returns.md (report rep-7)",
        "reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days",
        "reports: 3 reported items are not listed",
    ]


def test_a_server_without_reports_prints_no_report_line(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an answer with no `reports`, a null one or one with no open report
    prints a report line."""
    none_open = {
        "missing": 0,
        "incorrect": 0,
        "outdated": 0,
        "oldest_at": None,
        "documents": [],
        "not_listed": 0,
        "unavailable": "",
    }
    for flagged in (
        {"items": [], "unavailable": ""},
        {"items": [], "unavailable": "", "reports": None},
        {"items": [], "unavailable": "", "reports": none_open},
    ):
        assert _report_lines(flagged) == ["flagged: 0"]
        wire.reply = {"flagged": flagged}
        assert _status(capsys, "--org", "acme") == (0, "flagged: 0\n", "")
    # The command counts the age to this machine's clock, and `--json` prints the answer.
    wire.reply = {"flagged": {"items": [], "unavailable": "", "reports": REPORTS}}
    code, out, _ = _status(capsys, "--org", "acme")
    assert code == 0 and "reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest " in out
    code, out, _ = _status(capsys, "--org", "acme", "--json")
    assert code == 0 and json.loads(out) == wire.reply


# ---- `loom curator opinions`: a request for the model's opinion on chosen proposals ----

ID_DEPLOY = "019a0000-0000-7000-8000-000000000001"
ID_REFUND = "019a0000-0000-7000-8000-000000000002"
ID_ON_CALL = "019a0000-0000-7000-8000-000000000003"
ID_PAYROLL = "019a0000-0000-7000-8000-000000000004"
# A second pending proposal under `deploy-window`.
ID_DEPLOY_TWO = "019a0000-0000-7000-8000-000000000005"
# The pending proposals of the namespace, as `memory.proposals` lists them.
PENDING = [
    {"memory_id": ID_DEPLOY, "memory_key": "deploy-window"},
    {"memory_id": ID_REFUND, "memory_key": "refund-window"},
    {"memory_id": ID_ON_CALL, "memory_key": "on-call"},
    {"memory_id": ID_PAYROLL, "memory_key": "payroll-note"},
]
SHARED = [*PENDING, {"memory_id": ID_DEPLOY_TWO, "memory_key": "deploy-window"}]
ALL_KEYS = ("deploy-window", "refund-window", "on-call", "payroll-note")
REQUEST_ID = "curq-1799999940"
STARTS = "starts at the curator's next check, within 5 minutes; a sent request cannot be withdrawn"
PLAN_LINES = [
    f"  deploy-window  {ID_DEPLOY}",
    f"  refund-window  {ID_REFUND}",
    f"  on-call        {ID_ON_CALL}",
    "passed over 1:",
    "  payroll-note: Marked or read as sensitive",
    "estimated cost: $0.0042 for 3 calls",
    STARTS,
]
OVER = "loom curator: at most 20 proposals a request\n"


class _Asker:
    """A server that lists the pending proposals under the keys asked for and answers a
    request for opinions with its plan: every id asked about but the ones in
    `passed_over`. It keeps each op called and each body. `refusal`, when set, answers
    the request instead, with status 409. `noted` holds, by operation, the keys its
    answer carries beside its fields."""

    def __init__(self) -> None:
        self.noted: dict[str, dict[str, Any]] = {}
        self.pending = PENDING
        self.passed_over = {ID_PAYROLL: ("sensitive", "Marked or read as sensitive")}
        self.usd: float | None = 0.0042
        self.refusal: dict[str, Any] | None = None
        self.next_cursor = ""
        self.calls: list[str] = []
        self.listed: list[dict[str, Any]] = []
        self.requests: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        self.calls.append(op)
        if op == "memory.proposals":
            self.listed.append(body)
            rows = [p for p in self.pending if p["memory_key"] in body["memory_keys"]]
            listing = {"proposals": rows, "next_cursor": self.next_cursor}
            return httpx.Response(200, json={**listing, **self.noted.get(op, {})})
        assert op == "curator.opinions_request", op
        self.requests.append(body)
        if self.refusal is not None:
            return httpx.Response(409, json={"detail": self.refusal})
        return httpx.Response(200, json={**self.answer(body), **self.noted.get(op, {})})

    def answer(self, body: dict[str, Any]) -> dict[str, Any]:
        keys = {p["memory_id"]: p["memory_key"] for p in self.pending}
        asked = [i for i in body["memory_ids"] if i not in self.passed_over]
        filed = bool(asked) and not body["dry_run"]
        return {
            "dry_run": body["dry_run"],
            "asked": [{"memory_id": i, "memory_key": keys.get(i, "")} for i in asked],
            "passed_over": [
                {
                    "memory_id": i,
                    "memory_key": keys.get(i, ""),
                    "code": self.passed_over[i][0],
                    "title": self.passed_over[i][1],
                }
                for i in body["memory_ids"]
                if i in self.passed_over
            ],
            "estimate": {"calls": len(asked), "usd": self.usd, "priced": self.usd is not None},
            "starts_within_s": 300,
            "request_id": REQUEST_ID if filed else "",
            "state": "queued" if filed else "" if body["dry_run"] else "nothing_to_ask",
        }


def test_each_command_the_report_prints_carries_the_session_options(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command the report prints (the reminder task's read and its
    dismissal, the read and the list of the drafts, the report's `--json` form) leaves
    out the `--org` and `--server` the report was read with: copied, it runs on the
    server and org of the default session."""
    wire.reply = {**ANSWER, "stewardship": STEWARDSHIP, "drafts": DRAFTED}
    session = ["--org", "acme", "--server", "https://loom.example"]
    code, out, _ = _status(capsys, *session, prog="loom")
    assert code == 0
    commands = [line.split("`")[1] for line in out.splitlines() if "`loom " in line]
    assert sorted(" ".join(command.split()[1:3]) for command in commands) == [
        "curator status",
        "learnings list",
        "learnings show",
        "tasks dismiss",
        "tasks show",
    ]
    for command in commands:
        assert command.endswith(" --org acme --server https://loom.example")
        assert session_of(command) == ("acme", "https://loom.example", None)


@pytest.fixture
def asker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Asker:
    return _wired(monkeypatch, tmp_path, _Asker())


def _opinions(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, list[str], str]:
    """The exit code, the lines of stdout and stderr of `loom curator opinions`."""
    argv = ["curator", "opinions", "--namespace", "support", "--org", "acme", *args]
    code = cli.main(argv, prog="loom")
    printed = capsys.readouterr()
    return code, printed.out.splitlines(), printed.err


@pytest.mark.parametrize("flags", [(), ("--dry-run",)])
def test_opinions_prints_the_plan_the_cost_and_the_wait_and_sends_nothing(
    asker: _Asker, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    """Fails when a dry run sends `dry_run` false, when the keys are read with more
    than one listing, or when the plan leaves out a proposal asked about, one passed
    over with why, the estimated cost, the wait or the dry-run line."""
    code, out, err = _opinions(capsys, *ALL_KEYS, *flags)
    assert (code, err) == (0, "")
    assert out == [
        "would ask the model about 3 proposals:",
        *PLAN_LINES,
        "dry run: nothing was sent; re-run with --apply to send it",
    ]
    assert asker.calls == ["memory.proposals", "curator.opinions_request"]
    assert asker.listed[0]["memory_keys"] == list(ALL_KEYS)
    (sent,) = asker.requests
    assert sent["dry_run"] is True
    assert sent["memory_ids"] == [ID_DEPLOY, ID_REFUND, ID_ON_CALL, ID_PAYROLL]
    assert (sent["org"], sent["namespace"]) == ("acme", "support")


def test_apply_sends_the_request_and_names_the_status_command(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--apply` sends a dry run, makes a second request, or prints no
    request id or no command that shows the request's state."""
    code, out, err = _opinions(capsys, *ALL_KEYS, "--apply")
    assert (code, err) == (0, "")
    assert out == [
        "asks the model about 3 proposals:",
        *PLAN_LINES,
        f"sent: request {REQUEST_ID} is queued",
        "`loom curator status --namespace support --org acme` shows its state and the opinions",
    ]
    (sent,) = asker.requests
    assert sent["dry_run"] is False
    assert asker.calls == ["memory.proposals", "curator.opinions_request"]


def test_the_status_command_of_a_sent_request_carries_the_session_options(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command that shows a sent request's state leaves out the `--server`
    the request was sent with: copied, it reads the default session's server, which
    holds no such request. Fails too when a request sent with no session option prints
    one."""
    code, out, _ = _opinions(capsys, *ALL_KEYS, "--apply", "--server", "https://loom.example")
    assert code == 0
    command = out[-1].split("`")[1]
    assert command == (
        "loom curator status --namespace support --org acme --server https://loom.example"
    )
    assert session_of(command) == ("acme", "https://loom.example", None)
    # A run given no session option.
    argv = ["curator", "opinions", "--namespace", "support", *ALL_KEYS, "--apply"]
    assert cli.main(argv, prog="loom") == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        "`loom curator status --namespace support` shows its state and the opinions"
    )


def test_a_key_with_several_pending_rows_needs_an_id(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a key two pending proposals hold is asked about without the caller
    choosing one: the model would be sent a text the caller did not name."""
    asker.pending = SHARED
    code, out, err = _opinions(capsys, "deploy-window", "--apply")
    assert (code, out) == (1, [])
    assert err == (
        "loom curator: deploy-window is held by 2 pending proposals; name one with --id: "
        f"{ID_DEPLOY}, {ID_DEPLOY_TWO}\n"
    )
    assert asker.calls == ["memory.proposals"]
    # The id of another key's row does not choose between them.
    code, _, err = _opinions(capsys, "deploy-window", "--id", ID_REFUND)
    assert code == 1 and "is held by 2 pending proposals" in err
    assert asker.requests == []


def test_an_id_picks_one_row_of_a_shared_key(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--id` on a shared key asks about both rows or the other one, and
    when an `--id` with no key is not asked about."""
    asker.pending = SHARED
    code, out, _ = _opinions(capsys, "deploy-window", "refund-window", "--id", ID_DEPLOY_TWO)
    assert code == 0
    assert asker.requests[-1]["memory_ids"] == [ID_DEPLOY_TWO, ID_REFUND]
    assert out[1:3] == [f"  deploy-window  {ID_DEPLOY_TWO}", f"  refund-window  {ID_REFUND}"]
    # An id alone names a proposal with no key, and no listing is read for it.
    asker.calls.clear()
    code, _, _ = _opinions(capsys, "--id", ID_ON_CALL)
    assert code == 0
    assert asker.calls == ["curator.opinions_request"]
    assert asker.requests[-1]["memory_ids"] == [ID_ON_CALL]
    # A key and the id of its one row name one proposal, once.
    code, _, _ = _opinions(capsys, "refund-window", "--id", ID_REFUND)
    assert code == 0 and asker.requests[-1]["memory_ids"] == [ID_REFUND]


def test_a_key_with_no_pending_proposal_stops_the_command(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a key that names no pending proposal is dropped and the others are
    asked about, or when a listing cut by its limit is read as the whole of the keys."""
    code, out, err = _opinions(capsys, "deploy-window", "no-such\nkey", "--apply")
    assert (code, out) == (1, [])
    # A line break in the key stays on the line.
    assert err == "loom curator: no pending proposal holds no-such\\nkey\n"
    assert asker.requests == []
    # A command that names no proposal makes no call.
    asker.calls.clear()
    code, _, err = _opinions(capsys)
    assert (code, asker.calls) == (1, [])
    assert err == "loom curator: name a proposal by its KEY or with --id\n"
    asker.next_cursor = "more"
    code, _, err = _opinions(capsys, "deploy-window")
    assert code == 1 and "more proposals wait under these keys than one listing reads" in err
    assert asker.requests == []


def test_twenty_one_proposals_stop_the_command_before_any_request(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the bound is left to the server's refusal of a request, and when ids
    and keys that together name 21 proposals are sent."""
    keys = [f"key-{n}" for n in range(21)]
    code, out, err = _opinions(capsys, *keys, "--apply")
    assert (code, out, err) == (1, [], OVER)
    assert asker.calls == []
    # 20 keys are inside the bound.
    asker.pending = [{"memory_id": f"id-{n}", "memory_key": f"key-{n}"} for n in range(20)]
    code, out, _ = _opinions(capsys, *keys[:20])
    assert code == 0 and out[0] == "would ask the model about 20 proposals:"
    # 20 keys and the id of another proposal are 21.
    asker.calls.clear()
    code, _, err = _opinions(capsys, *keys[:20], "--id", ID_PAYROLL)
    assert (code, err) == (1, OVER)
    assert asker.calls == ["memory.proposals"]


def test_an_unknown_price_prints_unknown(asker: _Asker, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when a model with no listed price prints a zero cost."""
    asker.usd = None
    code, out, _ = _opinions(capsys, "deploy-window")
    assert code == 0
    assert out == [
        "would ask the model about 1 proposal:",
        f"  deploy-window  {ID_DEPLOY}",
        "estimated cost: unknown (the model has no listed price) for 1 call",
        STARTS,
        "dry run: nothing was sent; re-run with --apply to send it",
    ]


def test_a_refusal_prints_its_reason(asker: _Asker, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when a refused request ends without what is not met and who changes it, or
    without the open request's state and id, and when a refusal exits 0."""
    asker.refusal = {
        "code": "PRECONDITION_FAILED",
        "message": "`The org's model calls are on` does not hold; an org admin can change it",
        "gate": "model_calls",
        "title": "The org's model calls are on",
        "changed_by": "org_admin",
    }
    code, out, err = _opinions(capsys, "deploy-window", "--apply")
    assert (code, out) == (1, [])
    first, second = err.splitlines()
    assert first == "not met: The org's model calls are on; an org admin can change it"
    assert second.startswith("loom curator: [PRECONDITION_FAILED] ")
    asker.refusal = {
        "code": "PRECONDITION_FAILED",
        "message": f"a request for opinions is running in the namespace: {REQUEST_ID}",
        "request_id": REQUEST_ID,
        "state": "running",
    }
    code, out, err = _opinions(capsys, "deploy-window", "--apply")
    assert (code, out) == (1, [])
    assert err.splitlines()[0] == f"a request is already running: {REQUEST_ID}"
    # The mode gate's title says the mode is on, which it is in `findings`: the server's
    # message names the mode, and the command adds no line to it.
    not_assist = (
        "the namespace's curator mode is `findings`; opinions are asked for in `assist` "
        "mode, which a namespace admin sets"
    )
    asker.refusal = {
        "code": "PRECONDITION_FAILED",
        "message": not_assist,
        "gate": "mode",
        "title": "The namespace's curator mode is on",
        "changed_by": "namespace_admin",
    }
    code, out, err = _opinions(capsys, "deploy-window", "--apply")
    assert (code, out) == (1, [])
    assert err == f"loom curator: [PRECONDITION_FAILED] {not_assist}\n"
    # A refusal that names neither prints the dispatcher's line alone.
    asker.refusal = {"code": "PRECONDITION_FAILED", "message": "refused"}
    code, _, err = _opinions(capsys, "deploy-window")
    assert (code, err) == (1, "loom curator: [PRECONDITION_FAILED] refused\n")


def test_nothing_to_ask_prints_the_passed_over_rows(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a request that asked about nothing reads as sent, or when a row
    passed over with no key prints an empty name."""
    asker.passed_over["id-of-none"] = ("not_pending", "Not a pending proposal of this namespace")
    code, out, err = _opinions(capsys, "payroll-note", "--id", "id-of-none", "--apply")
    assert (code, err) == (0, "")
    assert out == [
        "nothing to ask: every proposal named was passed over",
        "  payroll-note: Marked or read as sensitive",
        "  id-of-none: Not a pending proposal of this namespace",
    ]
    assert asker.requests[-1]["dry_run"] is False
    # A plan that would ask about nothing says the same, and names no --apply.
    code, out, err = _opinions(capsys, "payroll-note")
    assert (code, err) == (0, "")
    assert out == [
        "nothing to ask: every proposal named was passed over",
        "  payroll-note: Marked or read as sensitive",
    ]


def test_json_prints_the_answer_alone(asker: _Asker, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when `--json` puts a line that is not the operation's answer on stdout."""
    argv = ["curator", "opinions", "--namespace", "support", "--org", "acme", *ALL_KEYS, "--json"]
    assert cli.main(argv) == 0
    printed = capsys.readouterr()
    assert json.loads(printed.out) == asker.answer(asker.requests[-1])
    assert asker.requests[-1]["dry_run"] is True
    assert printed.err == "dry run: nothing was sent; re-run with --apply to send it\n"
    assert cli.main([*argv, "--apply"]) == 0
    printed = capsys.readouterr()
    assert json.loads(printed.out)["request_id"] == REQUEST_ID
    assert printed.err == ""


def test_opinions_prints_the_notes_after_the_plan_and_none_with_json(
    asker: _Asker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plan or the filed request is printed without what its answer says
    the server did not apply or could not read; when the notes change the lines printed;
    when the notes of the listing that resolves the keys, which is not printed, are
    printed; or when `--json`, whose answer holds both keys, prints them again."""
    plan = _opinions(capsys, *ALL_KEYS)
    filed = _opinions(capsys, *ALL_KEYS, "--apply")
    asker.noted = {
        "curator.opinions_request": NOTED,
        "memory.proposals": {"degraded": ["the listing"]},
    }
    assert _opinions(capsys, *ALL_KEYS) == (0, plan[1], NOTES)
    assert _opinions(capsys, *ALL_KEYS, "--apply") == (0, filed[1], NOTES)
    code, out, err = _opinions(capsys, *ALL_KEYS, "--apply", "--json")
    answer = json.loads("\n".join(out))
    assert (code, err) == (0, "") and {name: answer[name] for name in NOTED} == NOTED


def test_the_opinions_help_says_what_is_sent_and_that_nothing_is_without_apply(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when `loom curator opinions --help` leaves out what goes to the model
    provider, the cut, the bound, that a sent request stays sent, or who may ask, and
    when the cut or the bound it states is not the server's."""
    from server.memory.api.models_curator import CuratorOpinionsRequestInput
    from server.memory.domain import curator as codes

    with pytest.raises(SystemExit) as shown:
        cli.main(["curator", "opinions", "--help"])
    assert shown.value.code == 0
    said = " ".join(capsys.readouterr().out.split())
    for words in (
        "the namespace's guide and the text of each named proposal, cut to 2,000 characters",
        "the deployment's model provider",
        "Nothing is sent to a model without `--apply`",
        "at most 20 proposals",
        "A sent request cannot be withdrawn",
        "The caller is a namespace admin",
    ):
        assert words in said, words
    assert codes.OPINION_TEXT_MAX == 2000
    bound = next(
        m.max_length
        for m in CuratorOpinionsRequestInput.model_fields["memory_ids"].metadata
        if hasattr(m, "max_length")
    )
    assert bound == cli_curator.OPINIONS_MAX == 20


def _request(**fields: Any) -> dict[str, Any]:
    """A request as `curator.status` serves it under `opinions.request`."""
    return {
        "request_id": REQUEST_ID,
        "state": "done",
        "filed_at": "2027-01-15T07:59:00.000Z",
        "asked": 3,
        "answered": 3,
        "calls": 3,
        "usd": 0.0041,
        "model": "",
        "model_title": "",
        **fields,
    }


DONE = f"request {REQUEST_ID}: done, 3 of 3 answered, $0.0041"


def _request_lines(
    wire: _Wire, capsys: pytest.CaptureFixture[str], request: Any, **section: Any
) -> list[str]:
    wire.reply = {"opinions": {"items": [], "withheld": [], "request": request, **section}}
    code, out, err = _status(capsys)
    assert (code, err) == (0, "")
    return out.splitlines()


def test_status_prints_the_newest_request(wire: _Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when the request line leaves out the state, the answered count or the
    spend, prints a spend for a request no call was made for, prints a zero for an
    unknown cost, or drops the model's words for a request that stopped early."""
    assert _request_lines(wire, capsys, _request()) == [DONE]
    queued = _request(state="queued", answered=0, calls=0, usd=0.0)
    assert _request_lines(wire, capsys, queued) == [
        f"request {REQUEST_ID}: queued, 0 of 3 answered"
    ]
    unpriced = _request(state="running", answered=1, usd=None)
    assert _request_lines(wire, capsys, unpriced) == [
        f"request {REQUEST_ID}: running, 1 of 3 answered, cost unknown"
    ]
    over_cap = "The curator's share of the namespace's daily cost cap is spent"
    early = _request(answered=1, usd=0.0014, model="over_cap", model_title=over_cap)
    assert _request_lines(wire, capsys, early) == [
        f"request {REQUEST_ID}: done, 1 of 3 answered, $0.0014 ({over_cap})"
    ]
    # The model's words are for a request that stopped early: all answered prints none.
    assert _request_lines(wire, capsys, _request(model_title=over_cap)) == [DONE]
    # The line follows the opinions lines, and a section that was not computed keeps it.
    wire.reply = {"opinions": {**OPINIONS, "request": _request()}}
    _, out, _ = _status(capsys)
    assert out.splitlines() == [*SERVED, DONE]
    assert _request_lines(wire, capsys, _request(), unavailable="too_large") == [
        "opinions: not computed (too_large)",
        DONE,
    ]


def test_status_prints_no_request_line_for_an_answer_without_one(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a namespace with no request, or a server that sends none, prints a
    request line."""
    for section in ({"items": [], "withheld": [], "request": None}, {"items": [], "withheld": []}):
        wire.reply = {"opinions": section}
        assert _status(capsys) == (0, "\n", "")


# ---------------------------------------------------------------- the decisions counted

# The `proposals` section of a server that counts decisions: 2 and 3 in a week, 8 and 30
# in the 30 days, one of them a person's decision against the model's opinion.
DECIDED: dict[str, Any] = {
    **ANSWER["proposals"],
    "decided_7d": 5,
    "accepted_7d": 2,
    "rejected_7d": 3,
    "accepted_30d": 8,
    "rejected_30d": 30,
    "overridden_30d": 1,
    # 43 days before CLOCK: the stored opinions reach back past the 30 days.
    "overridden_since": "2026-01-29T15:00:00.000Z",
    "overridden_unavailable": "",
}
DECIDED_LINE = (
    "  decided: 2 accepted, 3 rejected in the last 7 days; "
    "8 accepted, 30 rejected in the last 30 days"
)


def _proposal_lines(proposals: dict[str, Any]) -> list[str]:
    """The lines the command prints for a `proposals` section at CLOCK."""
    printed = cli_curator.render(
        {"proposals": proposals}, "loom curator status", "support", now=CLOCK
    )
    return printed.split("\n")


def test_status_prints_the_decided_line() -> None:
    """Fails when the line is not under the proposals line, when a 7-day count is
    printed for 30 days or accepted for rejected, when the decisions against the
    model's opinion are left out, or when the proposals line changes."""
    assert _proposal_lines(DECIDED) == [
        "proposals: 3 pending, oldest 12 days; 5 filed and 5 decided in the last 7 days",
        DECIDED_LINE + "; 1 against the model's opinion",
    ]
    # The line stays directly under the proposals line.
    assert _proposal_lines({**DECIDED, "over_scan_cap": True})[1:] == [
        DECIDED_LINE + "; 1 against the model's opinion",
        "  more are pending than memory.proposals lists at once",
    ]
    # A namespace with no stored opinion gets no clause on them, and one whose
    # opinions nobody decided against says 0.
    none = {**DECIDED, "overridden_30d": 0, "overridden_since": None}
    assert _proposal_lines(none)[1] == DECIDED_LINE
    agreed = {**DECIDED, "overridden_30d": 0}
    assert _proposal_lines(agreed)[1] == DECIDED_LINE + "; 0 against the model's opinion"


def test_the_since_note_is_printed_only_when_later_than_30_days_ago() -> None:
    """Fails when a count that covers less than the 30 days reads as the whole
    period's, or when a time 30 days back or earlier is printed as a limit."""
    # Twelve days before CLOCK: the count starts there.
    recent = {**DECIDED, "overridden_since": "2026-03-01T15:00:00.000Z"}
    assert _proposal_lines(recent)[1] == (
        DECIDED_LINE + "; 1 against the model's opinion since 2026-03-01T15:00:00.000Z"
    )
    # Exactly 30 days before CLOCK, and a time that is no time: no limit is printed.
    for since in ("2026-02-11T15:00:00.000Z", "soon"):
        assert _proposal_lines({**DECIDED, "overridden_since": since})[1] == (
            DECIDED_LINE + "; 1 against the model's opinion"
        )


def test_decisions_against_the_opinion_that_were_not_computed_say_why() -> None:
    """Fails when a count that was not computed prints as 0, or without its code."""
    cut = {
        **DECIDED,
        "overridden_30d": 0,
        "overridden_since": None,
        "overridden_unavailable": "too_large",
    }
    assert _proposal_lines(cut)[1] == (
        DECIDED_LINE + "; decisions against the model's opinion not computed (too_large)"
    )


def test_no_decided_line_from_a_server_that_sends_no_counts() -> None:
    """Fails when a server one build behind, whose answer holds `decided_7d` alone,
    gets a line of zeros."""
    assert _proposal_lines(ANSWER["proposals"]) == [REPORT[0]]


def _draft_lines(drafts: dict[str, Any]) -> list[str]:
    printed = cli_curator.render({"drafts": drafts}, "loom curator status", "support", now=CLOCK)
    return printed.split("\n")


def test_status_prints_the_draft_decisions_line() -> None:
    """Fails when the line is missing, names a count under another word, or is
    printed for a namespace where no draft waits and none was decided."""
    counted = {**DRAFTED, "accepted_30d": 1, "rejected_30d": 1, "rewritten_30d": 1}
    line = "  decided: 1 accepted, 1 rejected, 1 rewritten in the last 30 days"
    lines = _draft_lines(counted)
    # The section line, the decided line, a line a draft and the two that name the commands.
    assert lines[:2] == ["drafts: 2 of 20 waiting for review", line] and len(lines) == 6
    # Decided drafts are printed for a namespace where none waits.
    none_waits = {**counted, "open": 0, "items": [], "rejected_30d": 4, "rewritten_30d": 0}
    assert _draft_lines(none_waits) == [
        "drafts: 0 of 20 waiting for review",
        "  decided: 1 accepted, 4 rejected, 0 rewritten in the last 30 days",
    ]
    quiet = {**counted, "accepted_30d": 0, "rejected_30d": 0, "rewritten_30d": 0}
    assert _draft_lines({**quiet, "open": 0, "items": []}) == [""]
    # Drafts that wait are printed with the line, also when none was decided.
    assert _draft_lines(quiet)[:2] == [
        "drafts: 2 of 20 waiting for review",
        "  decided: 0 accepted, 0 rejected, 0 rewritten in the last 30 days",
    ]
    # The counts are served beside open drafts that could not be read.
    unread = {**none_waits, "unavailable": "unreadable"}
    assert _draft_lines(unread) == [
        "drafts: not computed (unreadable)",
        "  decided: 1 accepted, 4 rejected, 0 rewritten in the last 30 days",
    ]
    # A failed read of the counts sends zeros, which are not printed as none decided.
    assert _draft_lines({**quiet, "unavailable": "unreadable"}) == [
        "drafts: not computed (unreadable)"
    ]


def test_no_draft_decisions_line_from_a_server_that_sends_no_counts() -> None:
    """Fails when a server one build behind gets a line of zeros with its drafts."""
    lines = _draft_lines(DRAFTED)
    assert lines[0] == "drafts: 2 of 20 waiting for review" and len(lines) == 5
    assert not any("decided" in line for line in lines)


# ------------------------------------------------------- chosen sections and the limit

REPO = Path(__file__).resolve().parents[2]
CUT_MORE = "; --limit N lists up to 50 a section"
CUT_MOST = "; 50 is the most a call lists"


def test_section_and_limit_are_sent_only_when_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a section given twice is sent twice, when the order given is lost,
    when the limit is not sent, or when the command sends an id list nobody named."""
    from server.memory.api.models_curator import CuratorStatusInput

    wire = _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    chosen = ("--section", "flagged", "--section", "stale", "--section", "flagged")
    code, _, err = _status(capsys, "--org", "acme", *chosen, "--limit", "50")
    assert (code, err) == (0, "")
    (sent,) = wire.bodies
    assert sent["sections"] == ["flagged", "stale"] and sent["limit"] == 50
    assert not {"memory_ids", "candidate_ids"} & set(sent)
    # The server's model reads the two fields as they were sent.
    read = CuratorStatusInput.model_validate(
        {name: sent[name] for name in ("org", "namespace", "sections", "limit")}
    )
    assert (read.org, read.namespace) == ("acme", "support")
    assert (read.sections, read.limit) == (["flagged", "stale"], 50)


def test_the_section_names_and_the_limits_are_the_servers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the server computes a section `--section` refuses, when the limit the
    cut line compares with or names is not the operation's, when the pointer names a
    producer the drafts are not stored under, or when a mistyped flag reaches the
    server."""
    import pydantic

    from server.memory.api.models_curator import CuratorStatusInput
    from server.memory.domain import curator as codes
    from server.memory.domain.definitions import CURATOR_DRAFT_KIND

    assert cli_curator.STATUS_SECTIONS == codes.STATUS_SECTIONS
    assert cli_curator.LIMIT_DEFAULT == CuratorStatusInput.model_fields["limit"].default
    assert cli_curator.LIMIT_DEFAULT == codes.PASS_SECTION_LIMIT
    most = CuratorStatusInput(org="acme", namespace="support", limit=cli_curator.LIMIT_MAX)
    assert most.limit == 50
    with pytest.raises(pydantic.ValidationError):
        CuratorStatusInput(org="acme", namespace="support", limit=cli_curator.LIMIT_MAX + 1)
    assert cli_curator.DRAFT_SOURCE_KIND == CURATOR_DRAFT_KIND
    wire = _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    for flags in (["--section", "nosuch"], ["--limit", "many"]):
        with pytest.raises(SystemExit) as refused:
            cli.main(["curator", "status", "--namespace", "support", *flags])
        assert refused.value.code == 2
    assert wire.bodies == []


def test_a_chosen_section_prints_its_lines_and_no_other(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a section the call did not ask for prints a line, when the state
    lines are dropped with a choice, or when the budget line is printed without its
    section or left out with it."""
    # As the server answers `--section stewardship`: every other section is null.
    chosen = {**dict.fromkeys(cli_curator.STATUS_SECTIONS), **ASSIST, "stewardship": STEWARDSHIP}
    wire.reply = chosen
    code, out, err = _status(capsys, "--section", "stewardship")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        *ASSIST_HEAD[:3],
        "stewardship: 3 overdue, 1 due, 2 with nobody to act",
        "reminders: inbox support-reviews",
        *REMINDER,
    ]
    assert wire.bodies[-1]["sections"] == ["stewardship"]
    wire.reply = {**chosen, "budget": BUDGET}
    _, out, _ = _status(capsys, "--section", "stewardship", "--section", "budget")
    assert [line.partition(":")[0] for line in out.splitlines()[:5]] == [
        "curator",
        "last pass",
        "model",
        "budget",
        "stewardship",
    ]
    assert wire.bodies[-1]["sections"] == ["stewardship", "budget"]


def _listing(count: int) -> dict[str, Any]:
    """A section that lists `count` findings."""
    items = [_item(f"fact-{n}", "harm_reported", "Reported harmful") for n in range(count)]
    return {"items": items, "unavailable": ""}


def _lines(answer: dict[str, Any], limit: int | None = None) -> list[str]:
    """The lines the command prints for `answer` at CLOCK, under `--limit` when given."""
    printed = cli_curator.render(answer, "loom curator status", "support", now=CLOCK, limit=limit)
    return printed.split("\n")


def test_a_list_as_long_as_the_limit_says_it_may_be_cut() -> None:
    """Fails when a list the answer cut at the limit reads as the whole list, when a
    shorter one says it was cut, when the line names the default while `--limit` asked
    for another number, when it offers `--limit` at the most a call lists, or when it
    is not under what the section says of itself."""
    more = f"  showing the first 20, and there may be more{CUT_MORE}"
    full = _lines({"flagged": _listing(20)})
    assert full[:3] == [
        "flagged: 20",
        more,
        "  Reported harmful: fact-0  fix with memory.update_by_id",
    ]
    assert not any("showing" in line for line in _lines({"flagged": _listing(19)}))
    assert _lines({"flagged": _listing(5)}, limit=5)[1] == (
        f"  showing the first 5, and there may be more{CUT_MORE}"
    )
    assert _lines({"stale": _listing(50)}, limit=50)[1] == (
        f"  showing the first 50, and there may be more{CUT_MOST}"
    )
    stale = {**_listing(20), "citing_unavailable": "too_large"}
    assert _lines({"stale": stale})[:3] == [
        "stale: 20",
        "  facts that cite a document: not computed (too_large)",
        more,
    ]
    # The reported documents are cut at the same limit: the line follows the last one,
    # also under a flagged section that was not computed.
    documents = [
        {"source_uri": f"kb://doc-{n}.md", "count": 1, "ref": f"rep-{n}"} for n in range(20)
    ]
    reports = {**REPORTS, "documents": documents}
    tail = [
        "  Reported document (1): kb://doc-19.md (report rep-19)",
        f"  showing the first 20 reported documents, and there may be more{CUT_MORE}",
        "reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days",
    ]
    for flagged in (
        {"items": [], "unavailable": "", "reports": reports},
        {"items": [], "unavailable": "too_large", "reports": reports},
    ):
        assert _lines({"flagged": flagged})[20:23] == tail
    fewer = {"items": [], "unavailable": "", "reports": {**REPORTS, "documents": documents[:19]}}
    assert not any("showing" in line for line in _lines({"flagged": fewer}))


def _opinions_on(count: int) -> list[dict[str, Any]]:
    return [{**OPINIONS["items"][0], "memory_key": f"proposal-{n}"} for n in range(count)]


def test_a_cut_opinion_list_names_its_total() -> None:
    """Fails when a cut opinion list does not say how many opinions the namespace
    holds, when a total is claimed by an answer that holds none, when a whole list says
    it was cut, or when the total of a server that counts its `earlier_guide` items
    among the opinions is printed for the list this command moved them out of."""
    listed = {"items": _opinions_on(20), "withheld": [], "unavailable": ""}
    counted = {**ANSWER["proposals"], "with_opinion": 34, "opinion_withheld": 0}
    assert _lines({"proposals": counted, "opinions": listed})[1:3] == [
        "opinions: 20",
        f"  showing the first 20 of 34{CUT_MORE}",
    ]
    assert _lines({"opinions": listed})[:2] == [
        "opinions: 20",
        f"  showing the first 20, and there may be more{CUT_MORE}",
    ]
    whole = _lines({"proposals": {**counted, "with_opinion": 20}, "opinions": listed})
    assert not any("showing" in line for line in whole)
    first, second, third = _opinions_on(3)
    older = {"items": [first, {**second, "earlier_guide": True}, third], "unavailable": ""}
    printed = _lines({"proposals": {**ANSWER["proposals"], "with_opinion": 3}, "opinions": older})
    assert printed[1] == "opinions: 2" and printed[4] == "needs a new opinion: 1"
    assert not any("showing" in line for line in printed)


def test_the_budget_line_names_the_caps_window() -> None:
    """Fails when the line reads as a spend over 24 hours, which the cap's window of
    the current hour and the 24 before it is not, or when its words part from the
    dashboard's."""
    capped = _lines({**ASSIST, "budget": BUDGET})[-1]
    uncapped = _lines({**ASSIST, "budget": {**BUDGET, "cap_usd": 0, "curator_cap_usd": 0}})[-1]
    assert capped == (
        "budget: the curator spent $0.0013 of its $1.2500 share over the current hour and "
        "the 24 before it; the namespace $0.7500 of its $5.0000 daily cost cap"
    )
    assert uncapped == (
        "budget: the curator spent $0.0013 of the namespace's $0.7500 over the current "
        "hour and the 24 before it; the namespace has no daily cost cap"
    )
    assert "in 24 hours" not in capped + uncapped
    assert cli_curator.BUDGET_WINDOW in capped and cli_curator.BUDGET_WINDOW in uncapped
    tab = (REPO / "frontend/src/views/admin/Curator.tsx").read_text(encoding="utf-8")
    assert cli_curator.BUDGET_WINDOW in tab


def test_the_newest_reminder_prints_its_task_and_the_commands(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the reminder's task cannot be read or closed without `--json`: the
    id, the posting time or a command is missing; when a command is printed for a task
    in an inbox the namespace does not own, or `dismiss` for a reminder that is closed;
    or when the commands do not start with the program the report was run as."""
    assert _stewardship_lines(wire, capsys, STEWARDSHIP)[1:] == [
        "reminders: inbox support-reviews",
        *REMINDER,
    ]
    lost = _stewardship_lines(wire, capsys, {**STEWARDSHIP, "inbox_ok": False})
    assert lost[2:] == [LAST_REMINDER]
    last = STEWARDSHIP["last_reminder"]
    closed = {**STEWARDSHIP, "last_reminder": {**last, "status": "wont_do"}}
    assert _stewardship_lines(wire, capsys, closed)[2:] == [
        LAST_REMINDER.replace("blocked", "wont_do"),
        REMINDER[1],
    ]
    # A server that serves the week and the status alone: no id, so no command.
    bare = {**STEWARDSHIP, "last_reminder": {"week": "2026-W11", "status": "blocked"}}
    assert _stewardship_lines(wire, capsys, bare)[2:] == ["  last reminder: 2026-W11, blocked"]
    # An id is served text: a line break in it is shown escaped, in the line and in
    # both commands.
    forged = {**STEWARDSHIP, "last_reminder": {**last, "task_id": "5f0c\nreminders: off"}}
    lines = _stewardship_lines(wire, capsys, forged)
    assert len(lines) == 5 and all("5f0c\\nreminders: off" in line for line in lines[2:])
    # An id that holds a space and a `;` is one shell word of each command: copied,
    # neither line runs a second command.
    spaced = {**STEWARDSHIP, "last_reminder": {**last, "task_id": "5f0c; id"}}
    read, close = (line.split("`")[1] for line in _stewardship_lines(wire, capsys, spaced)[3:])
    tasks = ["python", "-m", "loom", "tasks"]
    assert shlex.split(read) == [*tasks, "show", "5f0c; id", "--namespace", "support"]
    assert shlex.split(close) == [
        *tasks,
        *("dismiss", "5f0c; id", "--namespace", "support", "--reason", "TEXT"),
    ]
    assert parsed(read).task_id == "5f0c; id"
    wire.reply = {"stewardship": STEWARDSHIP}
    _, out, _ = _status(capsys, prog="loom")
    assert out.splitlines()[2:] == [line.replace("python -m loom", "loom") for line in REMINDER]


def test_a_draft_line_starts_with_its_id_and_the_pointer_follows() -> None:
    """Fails when a draft's line lacks the id `loom learnings show` takes, when the
    commands that read the drafts are missing or printed for drafts without an id, or
    when the content hash reaches the terminal."""
    pointer = [line.replace("python -m loom", "loom") for line in DRAFT_POINTER]
    printed = _draft_lines(DRAFTED)
    assert printed == ["drafts: 2 of 20 waiting for review", *DRAFT_LINES, *pointer]
    assert HASH not in "\n".join(printed)
    # A server that serves no id: the line without one, and no pointer.
    items = [{k: v for k, v in item.items() if k != "candidate_id"} for item in DRAFTED["items"]]
    assert _draft_lines({**DRAFTED, "items": items}) == [
        "drafts: 2 of 20 waiting for review",
        "  curator/gap/3f9a1c20b7d4: question current, evidence found",
        "  curator/gap/a81c\\n04e2f6b9: question expired, evidence unchecked (superseded)",
    ]
    # An id is served text: a line break in it is shown escaped.
    forged = {**DRAFTED, "items": [{**DRAFTED["items"][0], "candidate_id": "0b7c\nstale: 0"}]}
    assert _draft_lines(forged)[1].startswith("  0b7c\\nstale: 0  curator/gap/3f9a1c20b7d4: ")
    # A section that was not computed prints no pointer.
    assert _draft_lines({**DRAFTED, "unavailable": "unreadable"}) == [
        "drafts: not computed (unreadable)"
    ]


def test_the_commands_the_report_prints_parse() -> None:
    """Fails when a command the report tells a person to run is one the CLI refuses: a
    renamed subcommand or flag, or a required argument the line leaves out."""
    import re
    import shlex

    answer = {"drafts": DRAFTED, "flagged": _listing(1), "stewardship": STEWARDSHIP}
    report = cli_curator.render(answer, "loom curator status", "support", now=CLOCK)
    parser = cli.build_parser("loom")
    parsed = []
    for command in re.findall(r"`([^`]+)`", report):
        program, *words = shlex.split(command)
        assert program == "loom"
        args = parser.parse_args(words)
        parsed.append((args.cmd, args.action))
    assert parsed == [
        ("learnings", "show"),
        ("learnings", "list"),
        ("tasks", "show"),
        ("tasks", "dismiss"),
        ("curator", "status"),
    ]


def test_the_hint_repeats_the_flags_given(wire: _Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when the JSON the last line names is another answer than the one printed:
    the hint drops a section or the limit, or repeats a section given twice."""
    wire.reply = {"flagged": ANSWER["flagged"], "stale": ANSWER["stale"]}
    _, out, _ = _status(capsys, "--section", "flagged", "--limit", "50", prog="loom")
    assert out.rstrip("\n").split("\n")[-1] == (
        "`loom curator status --namespace support --section flagged --limit 50 --json` "
        "prints each write's arguments."
    )
    twice = ("--section", "stale", "--section", "flagged", "--section", "stale")
    _, out, _ = _status(capsys, *twice, prog="loom")
    assert out.rstrip("\n").split("\n")[-1] == (
        "`loom curator status --namespace support --section stale --section flagged --json` "
        "prints each write's arguments."
    )


def test_notes_go_to_standard_error_and_json_prints_none(
    wire: _Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a field the server did not apply or a read it could not make is not
    said, when a note lands in the report, or when `--json` prints beside the answer
    what the answer holds."""
    from loom import cli_output

    noted = {
        **ANSWER,
        "ignored_args": ["sections"],
        "degraded": ["flagged: the reports could not be read"],
    }
    wire.reply = noted
    code, out, err = _status(capsys, "--org", "acme")
    assert code == 0 and out.split("\n") == [*REPORT_ORG, ""]
    assert err.splitlines() == cli_output.notes(noted)
    assert err.splitlines() == [
        "not applied by the server: sections",
        "degraded: flagged: the reports could not be read",
    ]
    code, out, err = _status(capsys, "--org", "acme", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == noted


def test_the_notes_follow_the_report_in_a_file_that_takes_both_streams(
    wire: _Wire, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a note is written while the report is still in standard output's
    buffer: a file or a pipe that takes both streams then holds the notes first."""
    wire.reply = {
        **ANSWER,
        "ignored_args": ["sections"],
        "degraded": ["flagged: the reports could not be read"],
    }
    both = tmp_path / "both"
    # As a shell's `> both 2>&1` leaves them: standard output writes when its buffer
    # fills or is flushed, standard error at the end of each line.
    with (
        both.open("a", encoding="utf-8") as out,
        both.open("a", encoding="utf-8", buffering=1) as err,
        monkeypatch.context() as streams,
    ):
        streams.setattr(sys, "stdout", out)
        streams.setattr(sys, "stderr", err)
        code = cli.main(["curator", "status", "--namespace", "support", "--org", "acme"])
    assert code == 0
    assert both.read_text(encoding="utf-8").splitlines() == [
        *REPORT_ORG,
        "not applied by the server: sections",
        "degraded: flagged: the reports could not be read",
    ]


def test_a_limit_the_server_refuses_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command checks the limit's range itself, or prints a refused
    limit without the field the server names."""
    refusal = {
        "detail": {
            "code": "VALIDATION_FAILED",
            "message": "request body failed validation",
            "errors": [
                {
                    "type": "less_than_equal",
                    "loc": ["limit"],
                    "msg": "Input should be less than or equal to 50",
                }
            ],
        }
    }
    wire = _wired(monkeypatch, tmp_path, _Wire(refusal, status=422))
    code, out, err = _status(capsys, "--limit", "51")
    assert (code, out) == (1, "")
    assert err.startswith("loom curator: ")
    assert "  limit: Input should be less than or equal to 50" in err.splitlines()
    assert [sent["limit"] for sent in wire.bodies] == [51]


def test_the_status_help_names_the_sections_and_the_limit(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when the help leaves out a section `--section` takes, the limit's range,
    or the commands that read a reminder's task and a draft."""
    with pytest.raises(SystemExit) as shown:
        cli.main(["curator", "status", "--help"])
    assert shown.value.code == 0
    said = " ".join(capsys.readouterr().out.split())
    for name in cli_curator.STATUS_SECTIONS:
        assert f"`{name}`" in said, name
    for words in ("1 to 50", "loom tasks show", "loom tasks dismiss", "loom learnings show ID"):
        assert words in said, words
