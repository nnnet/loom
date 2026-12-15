"""`loom stewardship` (the Python SDK's command): `list` prints who answers for a
namespace's shared memories and documents, `show` prints one item with its reviews and
the content under review, `assign` names a steward and an interval, and `review` records
a review by the hash of the content read.

These tests fail when a flag is sent with a default nobody gave or a token names another
scope, when a memory is addressed without the agent that wrote it, when the content of
another row is printed as the target's, when a review's hash is read and sent in one
run, compared on the client or taken from a refusal, when a write is sent twice, when a
target that takes no review gets a command to record one, when a refusal exits 0 or
hides the server's code, and when a note of an answer reaches standard output.
"""

from __future__ import annotations

import json
import re
import shlex
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_args

import httpx
import pytest
from loom import cli, cli_proposals, cli_stewardship
from loom.cli_apply import APPLY_HINT
from pydantic import BaseModel

from server.cli.login import SDK_COMMANDS
from server.knowledge.api.models_knowledge import KnowledgeGetInput, KnowledgeGetOutput
from server.memory.api.models_crud import MemoryGetInput, MemoryGetOutput
from server.memory.api.models_stewardship import (
    StewardshipAssignInput,
    StewardshipAssignOutput,
    StewardshipGetInput,
    StewardshipGetOutput,
    StewardshipItem,
    StewardshipListInput,
    StewardshipListOutput,
    StewardshipReviewInput,
    StewardshipReviewOutput,
)
from server.memory.domain import stewardship as domain
from tests.unit.cli_commands import parsed
from tests.unit.clock_fake import ManualClock
from tests.unit.test_cli_curator import _wired

NOW = datetime(2027, 1, 15, 12, tzinfo=UTC).timestamp()
ASSIGNED = "2026-10-01T09:00:00Z"
RAN_OUT = "2027-01-10T09:00:00Z"
# The hash the deployment holds for the content, and another one.
SHA, OTHER = "a" * 64, "b" * 64
VERSION = 1765000000000000001
BEARER = "private-admin-bearer"
SCOPE = {"org": "acme", "namespace": "team"}
# What the session stamps on every call; the fake keeps `agent`, which the command sets
# for a memory.
SESSION = {"user_id": "-", "session_id": "-", "run_id": "-"}
CLI = {**SCOPE, "agent": "loom-cli"}
LIST, GET = cli_stewardship.LIST_OP, cli_stewardship.GET_OP
ASSIGN, REVIEW = cli_stewardship.ASSIGN_OP, cli_stewardship.REVIEW_OP
MEMORY_GET, DOCUMENT_GET = cli_stewardship.MEMORY_OP, cli_stewardship.DOCUMENT_OP
MEMORY = ("--kind", "memory", "glossary/sla", "--agent", "support-bot")
DOCUMENT = ("--kind", "document", "handbook/refunds.md")
NAMESPACE = ("--kind", "namespace")
MEMORY_TARGET = {"target_kind": "memory", "target_key": "glossary/sla", "agent": "support-bot"}
DOCUMENT_TARGET = {"target_kind": "document", "target_key": "handbook/refunds.md"}
MEMORY_NAME = "memory glossary/sla (agent support-bot)"
DOCUMENT_NAME = "document handbook/refunds.md"
PROGRAM = ["python", "-m", "loom"]
# The words every command the family prints carries after its target.
WHERE = ["--namespace", "team", "--org", "acme"]
MEMORY_GONE = (
    "unavailable for review: the memory was deleted, renamed, replaced by another, marked "
    "as wrong or sensitive, or grew past 16 KiB"
)
DOCUMENT_GONE = (
    "unavailable for review: the document was deleted or moved, was written again by one "
    "user, or is stored without a content hash"
)
ENDED = (
    "not under stewardship: its stewardship was ended, and it takes no review until a "
    "namespace admin assigns an interval"
)
BLOCK = [
    f"{MEMORY_NAME}  overdue",
    "  steward      ana@example.com",
    "  interval     every 90 days",
    f"  assigned     by human:root at {ASSIGNED} (106d ago)",
    f"  next review  {RAN_OUT} (overdue 5d)",
]
REVIEWS = [
    "  reviews",
    "    confirmed  by human:ana  2026-10-12T09:00:00Z (95d ago)",
    "    correction_requested  by human:bo  2026-07-01T09:00:00Z (198d ago)  of earlier content",
]
MEMORY_CONTENT = [
    "content",
    f"  sha256       {SHA}",
    f"  version      {VERSION}",
    "  verified     by human:ana",
    "",
    "The SLA is four hours.",
]


def _item(**more: Any) -> dict[str, Any]:
    """An overdue memory under stewardship, as the four operations serve an item."""
    fields = {
        **MEMORY_TARGET,
        "steward": "ana@example.com",
        "responsible": "ana@example.com",
        "review_every_days": 90,
        "assigned_by": "human:root",
        "assigned_at": ASSIGNED,
        "state": "overdue",
        "next_review_at": RAN_OUT,
        **more,
    }
    return StewardshipItem(**fields).model_dump(mode="json")


def _document_item(**more: Any) -> dict[str, Any]:
    fields = {**DOCUMENT_TARGET, "agent": "-", "state": "never_reviewed", "next_review_at": None}
    return _item(**{**fields, **more})


def _fallback(**more: Any) -> dict[str, Any]:
    """The namespace's own row: a steward, no interval and no state."""
    fields = {"target_kind": "namespace", "target_key": "", "agent": "-", "steward": "bo"}
    unset = {"responsible": "", "review_every_days": 0, "state": None, "next_review_at": None}
    return _item(**{**fields, **unset, **more})


def _review(result: str, by: str, at: str, current: bool = True) -> dict[str, Any]:
    stamp = {"target_version": VERSION, "target_version_text": str(VERSION)}
    return {"result": result, "reviewed_by": by, "reviewed_at": at, **stamp} | {
        "of_current_content": current
    }


def _memory(**more: Any) -> dict[str, Any]:
    """The shared row of the memory under review, as `memory.get` serves it."""
    return {
        "found": True,
        "value": "The SLA is four hours.",
        "version": VERSION,
        "agent": "support-bot",
        "user_id": "-",
        "session_id": "-",
        "content_sha256": SHA,
        "verified_by": "human:ana",
        "verification": "human",
        **more,
    }


def _document(**more: Any) -> dict[str, Any]:
    return {
        "found": True,
        "source_uri": "handbook/refunds.md",
        "title": "Refunds",
        "content": "Refunds take five days.\nAsk support.\n",
        "doc_id": "doc-7",
        "revision": 4,
        "content_sha256": SHA,
        **more,
    }


def _address(row: dict[str, Any]) -> tuple[str, ...]:
    """What names a target: a memory's agent is part of it, and no other kind's is."""
    named = (row["target_kind"], row["target_key"])
    return (*named, row["agent"]) if row["target_kind"] == "memory" else named


class _Server:
    """A deployment's four stewardship operations and its two content reads. Each body
    is read through the operation's input model and kept without the session's user,
    session and run, and each answer is its output model's. `refusals` refuses one
    operation while the others are served, `extra` lays keys over one operation's
    answer, and a review of another hash than `sha` answers 409 with the hash held."""

    def __init__(self, *items: dict[str, Any]) -> None:
        self.items = {_address(item): item for item in items}
        self.reviews: list[dict[str, Any]] = []
        self.listing: dict[str, Any] = {}
        self.memory: dict[str, Any] | None = _memory()
        self.document: dict[str, Any] | None = _document()
        self.sha = SHA
        self.changed = True
        self.refusals: dict[str, tuple[int, dict[str, Any]]] = {}
        self.extra: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _review(self, body: dict[str, Any]) -> BaseModel | httpx.Response:
        asked = StewardshipReviewInput.model_validate(body)
        if asked.if_match_sha256 != self.sha:
            changed = {"code": "PRECONDITION_FAILED", "message": "the content changed"}
            return httpx.Response(409, json={"detail": {**changed, "current_sha256": self.sha}})
        confirmed = asked.result == "confirmed"
        after = {
            "state": "current" if confirmed else asked.result,
            "next_review_at": "2027-04-15T12:00:00Z" if confirmed else None,
        }
        return StewardshipReviewOutput(
            item=StewardshipItem(**{**self.items[_address(asked.model_dump())], **after})
        )

    def _answer(self, op: str, body: dict[str, Any]) -> BaseModel | httpx.Response:
        if op == LIST:
            StewardshipListInput.model_validate(body)
            return StewardshipListOutput(items=list(self.items.values()), **self.listing)
        if op == GET:
            held = self.items.get(_address(StewardshipGetInput.model_validate(body).model_dump()))
            return StewardshipGetOutput(
                found=held is not None, item=held, reviews=self.reviews if held else []
            )
        if op == ASSIGN:
            asked = StewardshipAssignInput.model_validate(body)
            held = self.items.get(_address(asked.model_dump()))
            return StewardshipAssignOutput(changed=self.changed, item=held)
        if op == REVIEW:
            return self._review(body)
        if op == MEMORY_GET:
            MemoryGetInput.model_validate(body)
            return MemoryGetOutput(**(self.memory or {"found": False}))
        assert op == DOCUMENT_GET, op
        uri = KnowledgeGetInput.model_validate(body).source_uri
        return KnowledgeGetOutput(**(self.document or {"found": False, "source_uri": uri}))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        session = {name: body.pop(name) for name in SESSION}
        assert session == SESSION, session
        self.calls.append((op, body))
        if op in self.refusals:
            status, detail = self.refusals[op]
            # A rollout's 503 names the wait a transport that resends would sit out.
            wait = {"Retry-After": "30"} if status == 503 else {}
            return httpx.Response(status, headers=wait, json={"detail": detail})
        answer = self._answer(op, body)
        if isinstance(answer, httpx.Response):
            return answer
        return httpx.Response(
            200, json={**answer.model_dump(mode="json"), **self.extra.get(op, {})}
        )


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_proposals.time, "time", ManualClock(NOW).time)


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    """A deployment that holds the overdue memory, a document and the fallback steward."""
    return _wired(monkeypatch, tmp_path, _Server(_item(), _document_item(), _fallback()))


def _run(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    """Run `loom stewardship <args> --namespace team --org acme`."""
    code = cli.main(["stewardship", *args, *WHERE])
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
    return [re.split(r" {2,}", line) for line in text.split("\n") if line]


def _command(action: str, *words: str, target: tuple[str, ...] = MEMORY) -> str:
    """A command as the family prints it for `target`: indented, one shell line."""
    return "  " + shlex.join([*PROGRAM, "stewardship", action, *target, *WHERE, *words])


def _record(result: str = "confirmed", target: tuple[str, ...] = MEMORY, sha: str = SHA) -> str:
    return _command("review", "--result", result, "--sha256", sha, "--apply", target=target)


def test_the_command_is_in_both_command_lists() -> None:
    assert "stewardship" in cli.COMMANDS and "stewardship" in SDK_COMMANDS
    assert ("stewardship", cli_stewardship) in cli.FAMILIES
    assert len(SDK_COMMANDS["stewardship"]) <= 200
    assert cli_stewardship.STATES == domain.STATES
    assert cli_stewardship.KINDS == get_args(domain.TargetKind)
    wire = tuple(result.replace("-", "_") for result in cli_stewardship.RESULTS)
    assert wire == get_args(domain.Result)


def test_list_prints_one_line_an_item_and_sends_only_what_was_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    items = [
        _item(
            target_key="deploy/window",
            agent="ops",
            steward="",
            responsible="bo@example.com",
            review_every_days=30,
            state="current",
            next_review_at="2027-02-01T09:00:00Z",
            problem="unassigned",
        ),
        _document_item(
            steward="group:eng",
            responsible="bo@example.com",
            review_every_days=180,
            problem="group_inactive",
            rewritten_since_review=True,
        ),
        _item(),
        _item(target_key="bad\x1bkey", state="due", next_review_at="2027-01-20T09:00:00Z"),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(*items))
    by_state = {"current": 1, "paused": 2, "overdue": 1, "never_reviewed": 1, "due": 1}
    counts = {"total": 4, "by_state": by_state, "by_problem": {"unassigned": 1}, "nobody_to_act": 2}
    server.listing = {"counts": counts, "fallback_steward": "bo@example.com"}
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "")
    # Only the scope the flags name and the session's own agent: the op's defaults decide.
    assert server.calls == [(LIST, CLI)]
    lines = out.split("\n")
    falls = "falls to bo@example.com"
    stored_again = "group_inactive, text stored again since the review"
    assert _cells("\n".join(lines[:4])) == [
        ["memory", "deploy/window", "ops", f"nobody, {falls}", "30d", "current"]
        + ["2027-02-01T09:00:00Z", "unassigned"],
        ["document", "handbook/refunds.md", "-", f"group:eng, {falls}", "180d", "never_reviewed"]
        + ["-", stored_again],
        ["memory", "glossary/sla", "support-bot", "ana@example.com", "90d", "overdue"]
        + [f"{RAN_OUT} (overdue 5d)"],
        ["memory", "bad\\x1bkey", "support-bot", "ana@example.com", "90d", "due"]
        + ["2027-01-20T09:00:00Z"],
    ]
    # Each column starts where the widest cell above or below it lets it.
    starts = [
        [cell.start(1) for cell in re.finditer(r"(?:^| {2,})(\S)", line)] for line in lines[:4]
    ]
    assert len({tuple(columns[:7]) for columns in starts}) == 1
    assert lines[4:] == [
        "4 items under stewardship in team: 1 never_reviewed, 1 overdue, 1 due, 1 current, "
        "2 paused, 1 unassigned, 2 with nobody to act",
        "fallback steward: bo@example.com",
        "",
    ]
    server.listing = {"fallback_steward": "bo@example.com", "fallback_problem": "steward_revoked"}
    code, out, _ = _run(capsys, "list")
    assert code == 0 and out.split("\n")[4:] == [
        "0 items under stewardship in team",
        "fallback steward: bo@example.com (steward_revoked)",
        "",
    ]


def test_list_flags_and_tokens_build_the_body(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = _run(capsys, "list", "--mine", "--problems", "--limit", "5")
    assert (code, err) == (0, "")
    assert server.calls == [(LIST, {**CLI, "mine": True, "problems_only": True, "limit": 5})]
    code, _, _ = _run(capsys, "list", "state=overdue", "state=due")
    assert code == 0 and server.calls[-1] == (LIST, {**CLI, "state": ["overdue", "due"]})
    for args, name in (
        (("--limit", "5", "limit=6"), "limit"),
        (("--mine", "mine=true"), "mine"),
        (("namespace=other",), "namespace"),
        (("org=other",), "org"),
    ):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert (
            err == f"loom stewardship list: {name} is set by a flag and by a field; give it once\n"
        )
    # `fields` leaves out of each item what a line prints, so it goes with --json.
    code, out, err = _run(capsys, "list", "fields=state")
    assert (code, out) == (2, "") and err.endswith("add --json\n")
    assert len(server.calls) == 2
    code, _, _ = _run(capsys, "list", "fields=state", "--json")
    assert code == 0 and server.calls[-1] == (LIST, {**CLI, "fields": ["state"]})
    # With no --org the token names the org, as on `loom call`.
    assert cli.main(["stewardship", "list", "--namespace", "team", "org=acme"]) == 0
    capsys.readouterr()
    assert server.calls[-1] == (LIST, CLI)
    assert "has no field 'bogus'" in _usage(capsys, "list", "bogus=1")
    # Only `list` takes the op's fields: a token after another action is a mistake.
    assert "unrecognized arguments: state=due" in _usage(capsys, "show", *MEMORY, "state=due")
    assert len(server.calls) == 4


def test_list_says_when_it_is_cut_and_when_nothing_matches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    counts = {"total": 1, "by_state": {"current": 1}}
    server.listing = {"counts": counts}
    tail = ["1 item under stewardship in team: 1 current", "fallback steward: none", ""]
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "")
    assert out.split("\n") == ["No item is under stewardship in this namespace.", *tail]
    for filtered in (("--mine",), ("--problems",), ("state=overdue",)):
        code, out, _ = _run(capsys, "list", *filtered)
        assert code == 0 and out.split("\n") == ["No item matches the filters.", *tail]
    server.items = {_address(_item()): _item()}
    server.listing = {"counts": counts, "truncated": True}
    code, out, _ = _run(capsys, "list", "--limit", "1")
    assert code == 0 and out.split("\n")[1:] == [
        *tail[:2],
        "the first 1 matching items are listed: raise --limit (at most 500), or narrow with "
        "--mine, --problems or state=<state>",
        "",
    ]


def test_list_json_is_the_answer(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    server.extra[LIST] = {"ignored_args": ["state"]}
    code, out, err = _run(capsys, "list", "--json")
    assert (code, err) == (0, "")
    answer = json.loads(out)
    assert [item["target_key"] for item in answer["items"]] == ["glossary/sla", *DOCUMENT[2:], ""]
    assert answer["ignored_args"] == ["state"] and set(answer) >= {"counts", "fallback_steward"}


def test_show_prints_the_item_its_reviews_the_content_the_hash_and_the_command(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.reviews = [
        _review("confirmed", "human:ana", "2026-10-12T09:00:00Z"),
        _review("correction_requested", "human:bo", "2026-07-01T09:00:00Z", current=False),
    ]
    code, out, err = _run(capsys, "show", *MEMORY)
    assert (code, err) == (0, "")
    # The stewardship read and the content read both name the agent that wrote the row.
    wrote = {**SCOPE, "agent": "support-bot"}
    assert server.calls == [
        (GET, {**wrote, "target_kind": "memory", "target_key": "glossary/sla"}),
        (MEMORY_GET, {**wrote, "memory_key": "glossary/sla"}),
    ]
    lines = out.split("\n")
    assert lines == [
        *BLOCK,
        *REVIEWS,
        "",
        *MEMORY_CONTENT,
        "",
        "To record that this content is still right, run:",
        _record(),
        "For another result, write correction-requested or needs-evidence in place of confirmed.",
        "",
    ]
    said = [*PROGRAM, "stewardship", "review", *MEMORY, *WHERE]
    assert shlex.split(lines[-3]) == [*said, "--result", "confirmed", "--sha256", SHA, "--apply"]
    # An item whose steward cannot act says who does and why; a value that is no text is
    # printed as JSON; a row edited since its attestation is not verified.
    held = _item(responsible="bo@example.com", problem="steward_no_grant", state="never_reviewed")
    server.items[_address(held)] = {**held, "next_review_at": None}
    server.reviews = []
    server.memory = _memory(value={"hours": 4, "name": "sl\u00e4"}, verification="stale")
    code, out, _ = _run(capsys, "show", *MEMORY)
    assert code == 0
    assert out.split("\n")[:11] == [
        f"{MEMORY_NAME}  never_reviewed",
        "  steward      ana@example.com",
        "  falls to     bo@example.com",
        "  problem      steward_no_grant",
        "  interval     every 90 days",
        f"  assigned     by human:root at {ASSIGNED} (106d ago)",
        "  reviews      none recorded",
        "",
        *MEMORY_CONTENT[:3],
    ]
    assert out.split("\n")[11:17] == [
        "  verified     no: edited since it was verified",
        "",
        "{",
        '  "hours": 4,',
        '  "name": "sl\u00e4"',
        "}",
    ]
    server.memory = _memory(verification="none", verified_by="", version=None)
    code, out, _ = _run(capsys, "show", *MEMORY)
    assert code == 0 and out.split("\n")[7:11] == [
        "",
        "content",
        f"  sha256       {SHA}",
        "  verified     no",
    ]


def test_show_of_a_document_prints_its_title_text_and_what_a_review_covers(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    pages = {"unit": "pages", "total": 14, "extracted": 12, "failed": [], "lost": ["images"]}
    server.document = _document(coverage=pages)
    code, out, err = _run(capsys, "show", *DOCUMENT)
    assert (code, err) == (0, "")
    # A document is one row whatever agent the call carries: the session's own is left.
    assert server.calls == [
        (GET, {**CLI, **DOCUMENT_TARGET}),
        (DOCUMENT_GET, {**CLI, "source_uri": "handbook/refunds.md"}),
    ]
    covers = "the title and the extracted text below; an edit to spacing or line breaks alone"
    assert out.split("\n") == [
        f"{DOCUMENT_NAME}  never_reviewed",
        "  steward      ana@example.com",
        "  interval     every 90 days",
        f"  assigned     by human:root at {ASSIGNED} (106d ago)",
        "  reviews      none recorded",
        "",
        "content",
        f"  sha256       {SHA}",
        "  revision     4, document id doc-7",
        f"  covers       {covers} keeps a review",
        "  partial      the extraction read 12 of 14 pages; not kept: images",
        "",
        "Refunds",
        "",
        "Refunds take five days.",
        "Ask support.",
        "",
        "To record that this content is still right, run:",
        _record(target=DOCUMENT),
        "For another result, write correction-requested or needs-evidence in place of confirmed.",
        "",
    ]
    assert "--agent" not in out
    # A file the extraction did not count, and a text without a title.
    server.document = _document(title="", coverage={"failed": ["page 3"]})
    code, out, _ = _run(capsys, "show", *DOCUMENT)
    assert code == 0 and out.split("\n")[10:14] == [
        "  partial      the extraction did not read the whole file",
        "",
        "Refunds take five days.",
        "Ask support.",
    ]
    server.document = _document(coverage={"unit": "", "total": 3, "extracted": 3})
    code, out, _ = _run(capsys, "show", *DOCUMENT)
    assert code == 0 and "  partial" not in out


def test_show_reads_no_content_for_an_item_that_takes_no_review(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    gone = {"state": "missing", "next_review_at": None}
    ended = {"review_every_days": 0, "state": None, "next_review_at": None}
    for target, change, said in (
        (MEMORY, gone, MEMORY_GONE),
        (DOCUMENT, gone, DOCUMENT_GONE),
        (MEMORY, ended, ENDED),
        (NAMESPACE, {}, ""),
    ):
        server.calls.clear()
        kept = dict(server.items)
        server.items = {address: {**item, **change} for address, item in kept.items()}
        code, out, err = _run(capsys, "show", *target)
        server.items = kept
        assert (code, err) == (0, "")
        # One call: the content of an item that takes no review is not read.
        assert server.ops() == [GET]
        assert "stewardship review" not in out and SHA not in out
        assert out.split("\n")[-2] == (
            said or f"  assigned     by human:root at {ASSIGNED} (106d ago)"
        )
        if change is ended:
            assert out.split("\n")[0] == f"{MEMORY_NAME}  not under stewardship"
            assert "  interval     none: stewardship ended" in out.split("\n")
    # The namespace takes a steward and neither an interval nor a review.
    code, out, _ = _run(capsys, "show", *NAMESPACE)
    assert code == 0 and out.split("\n") == [
        "namespace team  fallback steward",
        "  steward      bo",
        f"  assigned     by human:root at {ASSIGNED} (106d ago)",
        "",
    ]


def test_show_does_not_print_another_rows_content(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    words = "no live shared memory glossary/sla of agent support-bot was read"
    for other in (
        _memory(agent="other-bot"),
        _memory(user_id="u1"),
        _memory(session_id="s9"),
        {"found": False},
    ):
        server.memory = other
        code, out, err = _run(capsys, "show", *MEMORY)
        assert (code, err) == (0, "")
        assert out.split("\n")[-2] == f"no content to review: {words}"
        assert "The SLA" not in out and SHA not in out and "stewardship review" not in out
    hashless = "no content to review: the server sent no content hash with it"
    server.memory = _memory(content_sha256="")
    code, out, _ = _run(capsys, "show", *MEMORY)
    assert code == 0 and out.split("\n")[-2] == hashless and "The SLA" not in out
    server.document = _document(content_sha256=None)
    code, out, _ = _run(capsys, "show", *DOCUMENT)
    assert code == 0 and out.split("\n")[-2] == hashless
    assert "Refunds" not in out and "stewardship review" not in out
    server.document = None
    code, out, _ = _run(capsys, "show", *DOCUMENT)
    assert code == 0
    assert (
        out.split("\n")[-2] == "no content to review: no live document handbook/refunds.md was read"
    )


def test_show_of_a_target_never_assigned_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    never = "loom stewardship show: no steward was ever assigned to"
    listed = (
        "a memory is named by its key and the agent that wrote it; `python -m loom stewardship "
        "list --namespace team --org acme` prints both for every item under stewardship"
    )
    for json_flag in ((), ("--json",)):
        code, out, err = _run(capsys, "show", *MEMORY, *json_flag)
        assert (code, out) == (1, "")
        assert err.split("\n") == [f"{never} {MEMORY_NAME} in team", listed, ""]
        code, out, err = _run(capsys, "show", *DOCUMENT, *json_flag)
        assert (code, out, err) == (1, "", f"{never} {DOCUMENT_NAME} in team\n")
        code, out, err = _run(capsys, "show", *NAMESPACE, *json_flag)
        assert (code, out, err) == (1, "", "loom stewardship show: team has no fallback steward\n")
    # The op answers the same whether or not the item exists: nothing else is read.
    assert set(server.ops()) == {GET}


def test_the_listing_a_memory_never_assigned_names_carries_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom stewardship list` named for a memory no steward was assigned
    to leaves out the `--org` and `--server` the run was given: copied, it lists the
    default org on the default server. Fails too when a run given neither prints one."""
    _wired(monkeypatch, tmp_path, _Server())
    code, _, err = _run(capsys, "show", *MEMORY, "--server", "https://loom.example")
    listing = parsed(err.split("`")[1])
    assert code == 1
    assert (listing.cmd, listing.action, listing.namespace) == ("stewardship", "list", "team")
    assert (listing.org, listing.server, listing.profile) == ("acme", "https://loom.example", None)
    # A run given no session option.
    assert cli.main(["stewardship", "show", *MEMORY, "--namespace", "team"]) == 1
    assert "; `python -m loom stewardship list --namespace team` prints" in capsys.readouterr().err


def test_show_json_is_the_stewardship_answer_and_reads_no_content(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.reviews = [_review("confirmed", "human:ana", "2026-10-12T09:00:00Z")]
    server.extra[GET] = {"degraded": ["reviews: partial"]}
    code, out, err = _run(capsys, "show", *MEMORY, "--json")
    assert (code, err) == (0, "")
    answer = json.loads(out)
    assert answer["found"] is True and answer["item"] == _item()
    assert [r["reviewed_by"] for r in answer["reviews"]] == ["human:ana"]
    assert answer["degraded"] == ["reviews: partial"]
    assert server.ops() == [GET]


def test_a_target_is_checked_before_any_request(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    keyless = "needs a key: a memory's key, or a document's source_uri"
    refused = (
        (
            ("--kind", "memory", "glossary/sla"),
            "a memory is named by its key and the agent that "
            "wrote it: add --agent (the list prints it)",
        ),
        (("--kind", "memory", "--agent", "support-bot"), f"--kind memory {keyless}"),
        (("--kind", "document"), f"--kind document {keyless}"),
        (
            (*DOCUMENT, "--agent", "support-bot"),
            "--agent names the agent that wrote a memory; a document target has none",
        ),
        (
            (*NAMESPACE, "--agent", "support-bot"),
            "--agent names the agent that wrote a memory; a namespace target has none",
        ),
        ((*NAMESPACE, "glossary/sla"), "--kind namespace takes no key"),
    )
    for action, flags in (("show", ()), ("assign", ("--every", "90"))):
        for target, why in refused:
            code, out, err = _run(capsys, action, *target, *flags)
            assert (code, out, err) == (2, "", f"loom stewardship {action}: {why}\n")
    code, out, err = _run(
        capsys, "review", "--kind", "memory", "glossary/sla", "--result", "confirmed"
    )
    assert (code, out) == (2, "") and err.startswith("loom stewardship review: a memory is named")
    # The namespace takes no review: argparse lists the two kinds that do.
    assert "invalid choice: 'namespace'" in _usage(
        capsys, "review", *NAMESPACE, "--result", "confirmed"
    )
    assert server.calls == []


def test_assign_without_apply_prints_the_change(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = _run(capsys, "assign", *MEMORY, "--steward", "bo@example.com")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"would assign {MEMORY_NAME}",
        "  steward      ana@example.com -> bo@example.com",
        "  interval     every 90 days (kept)",
        APPLY_HINT,
        "",
    ]
    code, out, _ = _run(capsys, "assign", *MEMORY, "--every", "0", "--steward", "")
    assert code == 0 and out.split("\n")[1:3] == [
        "  steward      ana@example.com -> nobody",
        "  interval     every 90 days -> none: stewardship of the item ends",
    ]
    code, out, _ = _run(
        capsys, "assign", "--kind", "memory", "new/key", "--agent", "ops", "--every", "120"
    )
    assert code == 0 and out.split("\n") == [
        "would assign memory new/key (agent ops)",
        "  no steward was ever assigned",
        "  steward      nobody (kept)",
        "  interval     none -> every 120 days",
        APPLY_HINT,
        "",
    ]
    code, out, _ = _run(capsys, "assign", *NAMESPACE, "--steward", "ana@example.com")
    assert code == 0 and out.split("\n") == [
        "would assign namespace team",
        "  steward      bo -> ana@example.com",
        APPLY_HINT,
        "",
    ]
    # The new steward is printed without the spaces around it, and nobody when nothing
    # is left; the operation drops them too.
    for typed, stored in ((" bo@example.com ", "bo@example.com"), ("  ", "nobody")):
        code, out, _ = _run(capsys, "assign", *MEMORY, "--steward", typed)
        assert code == 0 and out.split("\n")[1] == f"  steward      ana@example.com -> {stored}"
    # A dry run reads the stored assignment and writes nothing.
    assert server.ops() == [GET] * 6


def test_assign_apply_sends_only_the_flags_given(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    target = {**SCOPE, **MEMORY_TARGET}
    code, out, err = _run(
        capsys, "assign", *MEMORY, "--steward", "bo@example.com", "--every", "90", "--apply"
    )
    assert (code, err) == (0, "")
    # One write and no read; a field no flag named is left out and keeps its stored value.
    assert server.calls == [
        (ASSIGN, {**target, "steward": "bo@example.com", "review_every_days": 90})
    ]
    assert out.split("\n") == [f"saved: {BLOCK[0]}", *BLOCK[1:], ""]
    code, _, _ = _run(capsys, "assign", *MEMORY, "--every", "120", "--apply")
    assert code == 0 and server.calls[-1] == (ASSIGN, {**target, "review_every_days": 120})
    for typed in ("", "  ", " bo@example.com "):
        code, _, _ = _run(capsys, "assign", *MEMORY, "--steward", typed, "--apply")
        assert code == 0 and server.calls[-1] == (ASSIGN, {**target, "steward": typed})
    code, out, _ = _run(capsys, "assign", *NAMESPACE, "--steward", "bo", "--apply")
    assert code == 0 and out.split("\n")[0] == "saved: namespace team  fallback steward"
    assert server.calls[-1] == (ASSIGN, {**CLI, "target_kind": "namespace", "steward": "bo"})
    server.changed = False
    last = {
        "result": "confirmed",
        "reviewed_by": "human:ana",
        "reviewed_at": "2026-10-12T09:00:00Z",
    }
    reviewed = _item(last_review={**last, "target_version": 1, "target_version_text": "1"})
    server.items[_address(reviewed)] = reviewed
    code, out, _ = _run(capsys, "assign", *MEMORY, "--every", "90", "--apply")
    assert code == 0 and out.split("\n") == [
        f"unchanged: {BLOCK[0]}",
        *BLOCK[1:],
        "  last review  confirmed by human:ana at 2026-10-12T09:00:00Z (95d ago)",
        "",
    ]
    code, out, _ = _run(
        capsys, "assign", "--kind", "memory", "k", "--agent", "ops", "--every", "0", "--apply"
    )
    assert (code, out) == (0, "unchanged: no steward was ever assigned to memory k (agent ops)\n")
    assert set(server.ops()) == {ASSIGN}


def test_assign_needs_a_steward_or_an_interval_and_the_namespace_takes_no_interval(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    for apply in ((), ("--apply",)):
        code, out, err = _run(capsys, "assign", *MEMORY, *apply)
        assert (code, out) == (2, "")
        assert err == (
            "loom stewardship assign: name a steward with --steward, an interval with --every, "
            "or both\n"
        )
        code, out, err = _run(
            capsys, "assign", *NAMESPACE, "--steward", "bo", "--every", "90", *apply
        )
        assert (code, out) == (2, "")
        assert (
            err
            == "loom stewardship assign: the namespace takes a fallback steward and no interval\n"
        )
    assert server.calls == []


def test_assign_json_prints_the_answer_or_the_read(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = _run(capsys, "assign", *MEMORY, "--every", "120", "--json")
    assert (code, err) == (0, f"{APPLY_HINT}\n")
    assert json.loads(out)["item"] == _item() and server.ops() == [GET]
    code, out, err = _run(capsys, "assign", *MEMORY, "--every", "120", "--apply", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"changed": True, "item": _item()}
    assert server.ops() == [GET, ASSIGN]


def test_review_without_apply_prints_the_content_its_hash_and_the_command(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.reviews = [
        _review("confirmed", "human:ana", "2026-10-12T09:00:00Z"),
        _review("correction_requested", "human:bo", "2026-07-01T09:00:00Z", current=False),
    ]
    code, out, err = _run(capsys, "review", *MEMORY, "--result", "confirmed")
    assert (code, err) == (0, "")
    assert server.ops() == [GET, MEMORY_GET]
    assert out.split("\n") == [
        "would record confirmed for:",
        *BLOCK,
        *REVIEWS,
        "",
        *MEMORY_CONTENT,
        "",
        "nothing was sent. To record this review of the content above, run:",
        _record(),
        "",
    ]
    assert shlex.split(out.split("\n")[-2])[-5:] == [
        "--result",
        "confirmed",
        "--sha256",
        SHA,
        "--apply",
    ]
    # `--apply` alone would be a usage error, so the hint that names it is not printed.
    assert APPLY_HINT not in out


def test_the_result_is_sent_in_the_ops_spelling(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    for flag, wire in (
        ("correction-requested", "correction_requested"),
        ("needs-evidence", "needs_evidence"),
    ):
        code, _, _ = _run(capsys, "review", *MEMORY, "--result", flag, "--sha256", SHA, "--apply")
        assert code == 0 and server.calls[-1][1]["result"] == wire
    wrong = _usage(capsys, "review", *MEMORY, "--result", "correction_requested", "--sha256", SHA)
    assert "invalid choice: 'correction_requested'" in wrong
    assert server.ops() == [REVIEW, REVIEW]


def test_the_printed_command_records_the_review(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    for target, named, sent in (
        (MEMORY, MEMORY_NAME, {**SCOPE, **MEMORY_TARGET}),
        (DOCUMENT, DOCUMENT_NAME, {**CLI, **DOCUMENT_TARGET}),
    ):
        code, out, _ = _run(capsys, "review", *target, "--result", "confirmed")
        assert code == 0
        printed = shlex.split(out.split("\n")[-2])
        assert printed[:3] == PROGRAM
        server.calls.clear()
        assert cli.main(printed[3:]) == 0
        said = capsys.readouterr()
        # One write and no read, with the target, the result and the hash and nothing else.
        assert server.calls == [(REVIEW, {**sent, "result": "confirmed", "if_match_sha256": SHA})]
        assert said.err == ""
        assert said.out.split("\n") == [
            f"recorded confirmed: {named}",
            "  state        current",
            "  next review  2027-04-15T12:00:00Z",
            "",
        ]


def test_a_printed_command_reads_back_a_key_and_an_agent_that_begin_with_a_dash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    memory = {"target_kind": "memory", "target_key": "-draft", "agent": "-bot"}
    document = {"target_kind": "document", "target_key": "-draft.md"}
    server = _wired(monkeypatch, tmp_path, _Server(_item(**memory), _document_item(**document)))
    server.memory, server.document = _memory(agent="-bot"), _document(source_uri="-draft.md")
    # Each target as a person types it, as a call names it, and the report's first token.
    for typed, sent, row in (
        (("memory", "--agent=-bot", "--", "-draft"), {**SCOPE, **memory}, "agent=-bot"),
        (("document", "--", "-draft.md"), {**CLI, **document}, "target_doc_id=doc-7"),
    ):
        typed = (*WHERE, "--kind", *typed)
        # The command `show` prints, run as printed, records a review of the target shown.
        assert cli.main(["stewardship", "show", *typed]) == 0
        record = shlex.split(capsys.readouterr().out.split("\n")[-3])
        server.calls.clear()
        assert cli.main(record[3:]) == 0
        assert server.calls == [(REVIEW, {**sent, "result": "confirmed", "if_match_sha256": SHA})]
        capsys.readouterr()
        # The report command names the same target to `loom reports file`.
        assert cli.main(["stewardship", "review", "--result", "correction-requested", *typed]) == 0
        report = shlex.split(capsys.readouterr().out.split("\n")[-4])
        args, tokens = cli.build_parser().parse_known_args(report[3:])
        assert (args.cmd, args.target_kind, args.target_key, tokens[0]) == (
            "reports",
            sent["target_kind"],
            sent["target_key"],
            row,
        )


def test_review_apply_without_a_hash_is_a_usage_error(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = _run(capsys, "review", *MEMORY, "--result", "confirmed", "--apply")
    assert (code, out) == (2, "")
    assert err == (
        "loom stewardship review: --apply needs --sha256, the hash of the content you read; "
        "run the command without --apply to print it\n"
    )
    assert server.calls == []


def test_apply_sends_the_flags_hash_and_changed_content_is_refused(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.sha = OTHER
    review = ("review", *MEMORY, "--result", "confirmed", "--sha256", SHA, "--apply")
    for json_flag in ((), ("--json",)):
        server.calls.clear()
        code, out, err = _run(capsys, *review, *json_flag)
        assert (code, out) == (1, "")
        assert err.split("\n") == [
            "loom stewardship review: the content changed after it was read, so no review was "
            "recorded. Read it again and review what it says now:",
            _command("show"),
            "",
        ]
        assert shlex.split(err.split("\n")[1]) == [*PROGRAM, "stewardship", "show", *MEMORY, *WHERE]
        # The flag's hash is what was sent, once; the hash the refusal carries is of
        # content nobody read, and is not printed.
        sent = {"result": "confirmed", "if_match_sha256": SHA}
        assert server.calls == [(REVIEW, {**SCOPE, **MEMORY_TARGET, **sent})]
        assert OTHER not in out + err
    # A 409 with another code is the server's own line.
    server.refusals[REVIEW] = (409, {"code": "PINNED_CONFLICT", "message": "a pinned row"})
    code, out, err = _run(capsys, *review)
    assert (code, out, err) == (1, "", "loom stewardship: [PINNED_CONFLICT] a pinned row\n")


def test_a_dry_run_names_a_hash_flag_that_is_not_the_hash_read(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    stale = "--sha256 is not the hash of this content as it reads now"
    code, out, _ = _run(capsys, "review", *MEMORY, "--result", "confirmed", "--sha256", OTHER)
    assert code == 0 and out.split("\n")[-4:] == [
        stale,
        "nothing was sent. To record this review of the content above, run:",
        _record(),
        "",
    ]
    code, out, _ = _run(capsys, "review", *MEMORY, "--result", "confirmed", "--sha256", SHA)
    assert code == 0 and stale not in out
    assert REVIEW not in server.ops()


def test_a_correction_request_prints_the_report_command(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    lead = (
        "A review holds no text. To say what is wrong, file a report on this content before "
        "the review (type the problem, then end the input):"
    )
    file = [*PROGRAM, "reports", "file", *WHERE, "--kind", "incorrect"]
    about = ["--target-kind", "memory", "--target-key", "glossary/sla", "--problem", "@-"]
    code, out, _ = _run(capsys, "review", *MEMORY, "--result", "correction-requested")
    assert code == 0
    closing = out.split("\n")[-5:]
    assert closing[0] == lead and closing[1].startswith("  python ")
    row = ["agent=support-bot", f"target_version={VERSION}", f"target_sha256={SHA}"]
    assert shlex.split(closing[1]) == [*file, *about, *row]
    assert closing[2:] == [
        "nothing was sent. To record this review of the content above, run:",
        _record("correction-requested"),
        "",
    ]
    # A read that served no version names the row by its agent and hash alone.
    server.memory = _memory(version=None)
    code, out, _ = _run(capsys, "review", *MEMORY, "--result", "correction-requested")
    assert code == 0 and shlex.split(out.split("\n")[-4])[-2:] == [row[0], row[2]]
    code, out, _ = _run(capsys, "review", *DOCUMENT, "--result", "correction-requested")
    assert code == 0
    about = ["--target-kind", "document", "--target-key", "handbook/refunds.md", "--problem", "@-"]
    copy = ["target_doc_id=doc-7", "target_version=4"]
    assert shlex.split(out.split("\n")[-4]) == [*file, *about, *copy]
    for result in ("confirmed", "needs-evidence"):
        code, out, _ = _run(capsys, "review", *MEMORY, "--result", result)
        assert code == 0 and "reports" not in out and lead not in out
    # The command files nothing and records nothing.
    assert set(server.ops()) == {GET, MEMORY_GET, DOCUMENT_GET}


def test_review_of_an_item_that_takes_none_exits_1(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    review = ("--result", "confirmed")
    unassigned = (
        "is not under stewardship in team; a namespace admin assigns a review interval first"
    )
    code, out, err = _run(capsys, "review", "--kind", "memory", "k", "--agent", "ops", *review)
    assert (code, out) == (1, "")
    assert err == f"loom stewardship review: memory k (agent ops) {unassigned}\n"
    held = server.items[_address(_item())]
    server.items[_address(held)] = {**held, "review_every_days": 0, "state": None}
    code, out, err = _run(capsys, "review", *MEMORY, *review)
    assert (code, out, err) == (1, "", f"loom stewardship review: {MEMORY_NAME} {unassigned}\n")
    server.items[_address(held)] = {**held, "state": "missing"}
    code, out, err = _run(capsys, "review", *MEMORY, *review)
    assert (code, out, err) == (1, "", f"loom stewardship review: {MEMORY_NAME} is {MEMORY_GONE}\n")
    # None of the three read the content.
    assert server.ops() == [GET] * 3
    server.items[_address(held)] = held
    server.memory = _memory(agent="other-bot")
    for json_flag in ((), ("--json",)):
        code, out, err = _run(capsys, "review", *MEMORY, *review, *json_flag)
        assert (code, out) == (1, "")
        assert err == (
            "loom stewardship review: no live shared memory glossary/sla of agent support-bot "
            "was read; nothing to review\n"
        )
    assert REVIEW not in server.ops()


def test_a_review_that_does_not_confirm_prints_no_next_date(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    review = ("--result", "needs-evidence", "--sha256", SHA, "--apply")
    code, out, err = _run(capsys, "review", *MEMORY, *review)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"recorded needs-evidence: {MEMORY_NAME}",
        "  state        needs_evidence",
        "  next review  none until a review confirms the content",
        "",
    ]


def test_a_refusal_prints_the_servers_code(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    review = ("review", *MEMORY, "--result", "confirmed", "--sha256", SHA, "--apply")
    assign = ("assign", *MEMORY, "--steward", "bo@example.com", "--apply")
    person = {"code": "AUTH_INSUFFICIENT", "message": "A review needs an authenticated person."}
    grant = {"code": "VALIDATION_FAILED", "message": "the steward holds no grant"}
    rollout = {"code": "OVERLOADED", "message": "not every replica records stewardship"}
    for op, argv, status, detail in (
        (REVIEW, review, 403, person),
        (ASSIGN, assign, 404, {"code": "RESOURCE_NOT_FOUND", "message": "no live memory"}),
        (ASSIGN, assign, 422, grant),
        # A write is sent once: a transport that resends would wait out the 30 seconds.
        (REVIEW, review, 503, {**rollout, "retry_after_s": 30}),
        (ASSIGN, assign, 503, {**rollout, "retry_after_s": 30}),
    ):
        server.calls.clear()
        server.refusals = {op: (status, detail)}
        code, out, err = _run(capsys, *argv)
        assert (code, out) == (1, "")
        assert err.split("\n")[0] == f"loom stewardship: [{detail['code']}] {detail['message']}"
        assert server.ops() == [op] and BEARER not in err
    # A read that is refused prints the same way and no command.
    server.refusals = {MEMORY_GET: (403, {"code": "AUTH_INSUFFICIENT", "message": "viewer only"})}
    code, out, err = _run(capsys, "show", *MEMORY)
    assert (code, out, err) == (1, "", "loom stewardship: [AUTH_INSUFFICIENT] viewer only\n")


def test_json_prints_the_answer_or_the_content_read(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    review = ("review", *MEMORY, "--result", "confirmed")
    code, out, err = _run(capsys, *review, "--sha256", SHA, "--apply", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out)["item"]["state"] == "current" and "recorded" not in out
    code, out, err = _run(capsys, *review, "--json")
    assert code == 0
    read = json.loads(out)
    assert (read["value"], read["content_sha256"]) == ("The SLA is four hours.", SHA)
    assert err.split("\n") == [
        "nothing was sent. To record this review of the content above, run:",
        _record(),
        "",
    ]


def test_notes_go_to_standard_error(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    server.extra[LIST] = {"ignored_args": ["state"]}
    code, out, err = _run(capsys, "list", "state=due")
    assert code == 0 and out and err == "not applied by the server: state\n"
    code, out, err = _run(capsys, "list", "state=due", "--json")
    assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["state"]
    # Both answers the text prints, in the order of the calls, after the text.
    server.extra = {GET: {"degraded": ["reviews"]}, MEMORY_GET: {"degraded": ["code \x1b[31m"]}}
    notes = "degraded: reviews\ndegraded: code \\x1b[31m\n"
    for argv in (("show", *MEMORY), ("review", *MEMORY, "--result", "confirmed")):
        code, out, err = _run(capsys, *argv)
        assert code == 0 and "degraded" not in out and err == notes
    server.extra = {ASSIGN: {"ignored_args": ["zzz"]}, REVIEW: {"ignored_args": ["zzz"]}}
    for argv in (
        ("assign", *MEMORY, "--every", "90", "--apply"),
        ("review", *MEMORY, "--result", "confirmed", "--sha256", SHA, "--apply"),
    ):
        code, out, err = _run(capsys, *argv)
        assert code == 0 and out and err == "not applied by the server: zzz\n"


def test_the_help_says_how_a_review_is_recorded(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as shown:
        cli.main(["stewardship", "review", "--help"])
    assert shown.value.code == 0
    said = " ".join(capsys.readouterr().out.split())
    documented = " ".join((cli_stewardship.__doc__ or "").split())
    for text in (said, documented):
        assert "A review binds the hash served with the content" in text
        assert "the command computes no hash, and content that changed since is refused" in text
        assert "never a service account or an agent's token" in text
        assert "being named the steward grants nothing" in text
        assert "A memory is named by its key and `--agent`, the agent that wrote it" in text
    for state in cli_stewardship.STATES:
        assert f" {state} " in documented
    for problem in get_args(domain.Problem):
        assert f" {problem} " in documented
