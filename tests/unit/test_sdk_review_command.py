"""`loom review show|confirm|withdraw`, against a server answering memory.get_by_id and
decision.review as the wire models serve them. These tests fail when `show` prints other
lines than the decision, its origin and confirmation, why a review is closed to the
caller in the server's words, the quote as served (its offset text, never one made from
milliseconds), its check flags and its full hash; when `--history` prints a record
other than as stored (the actor's prefix, a correction's texts, a withdrawn reject);
when it prints review records the server did not read as a decision nobody reviewed;
when it asks for the review records without `--history`; when a review is sent without
--apply or a yes at a terminal, or with another hash than the one given or shown."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_review
from loom.decision import DecisionClient

from server.memory.api.models_crud import MemoryGetByIdOutput
from server.memory.api.models_decision import DecisionReviewOutput
from server.memory.api.models_trust import (
    CheckFlagOut,
    Confirmation,
    ConfirmedBy,
    QuoteOut,
    ReviewEntry,
)

MID = "6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11"
SHA = "c97ace4c8fef2cee8fa0f3c9f52aab18dbd4f42438afe362ffb8f75ce4c04b84"
SAID = datetime(2026, 11, 3, 14, 12, tzinfo=UTC)
QUOTE = QuoteOut(
    text="so let's drop the Redis session cache and keep the in-process one at 18 MB",
    turn_id=4,
    speaker="Ben",
    offset_start_ms=754_000,
    offset_end_ms=760_000,
    said_at=SAID,
    recording_file=1,
    recording_files=1,
    offset_text="12:34 into the recording",
)
FLAG = CheckFlagOut(
    category="number",
    text="18",
    field="quote",
    quote_index=0,
    char_start=67,
    char_end=69,
    offset_ms=754_000,
    said_at=SAID,
)


def _decision(**over: Any) -> dict[str, Any]:
    out = MemoryGetByIdOutput(
        found=True,
        memory_id=MID,
        namespace="eng",
        memory_key="decision:redis",
        memory_type="decision",
        value="Decided Drop the Redis session cache.",
        content_sha256=SHA,
        origin="meeting",
        confirmation=Confirmation(),
        check_flags=[FLAG],
        quote=QUOTE,
    )
    for name, value in over.items():
        setattr(out, name, value)
    return json.loads(out.model_dump_json())


def _review(at: str, action: str, actor: str, **over: Any) -> ReviewEntry:
    return ReviewEntry(
        review_id=over.pop("review_id", f"r-{at}"),
        action=action,
        via="decision.review",
        actor=actor,
        at=datetime.fromisoformat(f"2026-03-{at}:00+00:00"),
        participant=over.pop("participant", False),
        **over,
    )


def _reviewed(**over: Any) -> dict[str, Any]:
    out = DecisionReviewOutput(
        changed=True,
        memory_id=MID,
        namespace="eng",
        version=7,
        content_sha256=SHA,
        status="active",
        confirmation=Confirmation(
            state="confirmed",
            by=[ConfirmedBy(actor="human:ana@acme.com", at=SAID, participant=True)],
        ),
        review_id="r1",
        actor="human:ana@acme.com",
        check_flags_reviewed=1,
        sha256_before=SHA,
        participant=True,
    )
    for name, value in over.items():
        setattr(out, name, value)
    return json.loads(out.model_dump_json())


class _Server:
    def __init__(self) -> None:
        self.answer: dict[str, Any] = _decision()
        self.reviewed: dict[str, Any] = _reviewed()
        self.refusal: dict[str, Any] | None = None  # decision.review's
        self.read_refusal: dict[str, Any] | None = None  # memory.get_by_id's
        self.calls: list[dict[str, Any]] = []
        self.reviews: list[dict[str, Any]] = []
        self.requests: list[str] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        self.requests.append(op)
        if op == "ops.capabilities":
            ops = [
                {"name": "memory.get_by_id", "required_role": "VIEWER"},
                {"name": "decision.review", "required_role": "VIEWER"},
            ]
            return httpx.Response(
                200, json={"build_commit": "abc1234", "schema_version": "1", "ops": ops}
            )
        if op == "decision.review":
            self.reviews.append(json.loads(request.content))
            if self.refusal is not None:
                return httpx.Response(403, json={"detail": self.refusal})
            return httpx.Response(200, json=self.reviewed)
        assert op == "memory.get_by_id", op
        self.calls.append(json.loads(request.content))
        if self.read_refusal is not None:
            return httpx.Response(403, json={"detail": self.read_refusal})
        return httpx.Response(200, json=self.answer)


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    wire = _Server()
    for name in ("LOOM_PROFILE", "LOOM_MENTOR_BRIEF", "LOOM_AUTO_RUN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_BASE_URL", "http://example.invalid")
    monkeypatch.setenv("LOOM_API_KEY", "private-pipeline-bearer")
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    real_client = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(wire)
        kwargs.pop("http2", None)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return wire


def _run(*argv: str) -> int:
    return cli.main(["review", "show", MID, "--namespace", "eng", "--org", "acme", *argv])


def test_show_prints_the_decision_its_quote_flags_and_hash(
    server: _Server, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    saved = tmp_path / "d.json"
    assert _run("--save", str(saved)) == 0
    assert capsys.readouterr().out == (
        "Decided Drop the Redis session cache.\n"
        "From a meeting transcript · unconfirmed\n"
        "Quote, Ben · 12:34 into the recording · 2026-11-03 14:12 UTC:\n"
        "  so let's drop the Redis session cache and keep the in-process one at 18 MB\n"
        "Check the number 18 at 12:34 into the recording\n"
        f"content_sha256 {SHA}\n"
        f"Saved {saved}. Confirm with: loom review confirm {MID} --namespace eng --from "
        f"{saved} --apply\n"
    )
    assert json.loads(saved.read_text()) == {
        "memory_id": MID,
        "namespace": "eng",
        "content_sha256": SHA,
    }
    # The review records are asked for with --history only.
    assert [c.get("include_reviews") for c in server.calls] == [None]


def test_the_quote_offset_is_the_served_text(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    later = QUOTE.model_copy(
        update={
            "offset_start_ms": 5_000,
            "recording_file": 2,
            "recording_files": 2,
            "offset_text": "0:05 into recording 2 of 2",
            "said_at": datetime(2026, 11, 3, 14, 20, tzinfo=UTC),
            "link": "https://zoom.example/rec/2",
            "link_kind": "recording",
        }
    )
    server.answer = _decision(quote=later, check_flags=[])
    assert _run() == 0
    out = capsys.readouterr().out
    assert "Quote, Ben · 0:05 into recording 2 of 2 · 2026-11-03 14:20 UTC:\n" in out
    assert "Open: https://zoom.example/rec/2 (opens at the start)\n" in out
    # A quote with offset milliseconds and no offset text prints no offset.
    bare = later.model_copy(
        update={"offset_text": "", "link": "https://zoom.example/t", "link_kind": "transcript"}
    )
    server.answer = _decision(quote=bare, check_flags=[])
    assert _run() == 0
    out = capsys.readouterr().out
    assert "Quote, Ben · 2026-11-03 14:20 UTC:\n" in out
    assert "0:05" not in out
    assert "Open: https://zoom.example/t\n" in out


def test_the_confirmation_names_people_without_their_prefix(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    confirmed = Confirmation(
        state="confirmed",
        by=[
            ConfirmedBy(actor="human:ana@acme.com", at=SAID, participant=True),
            ConfirmedBy(actor="human:<erased>", at=SAID, participant=False),
        ],
        process_checked=True,
    )
    server.answer = _decision(confirmation=confirmed, check_flags=[])
    assert _run() == 0
    assert (
        "From a meeting transcript · confirmed by ana@acme.com (participant) and <erased>"
        " · checked by a process\n"
    ) in capsys.readouterr().out


def test_history_prints_each_record_as_stored(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    reviews = [
        _review("04T14:02", "confirm", "human:ana@acme.com", participant=True),
        _review(
            "05T09:40",
            "correct",
            "human:ben@acme.com",
            fields=["outcome", "alternatives"],
            before="Keep the in-process cache at 64 MB",
            after=None,
        ),
        _review("05T10:12", "withdraw", "human:ben@acme.com", withdraws="r-05T09:40"),
        _review(
            "06T08:00",
            "reject",
            "human:cy@acme.com",
            review_id="rej",
            reason="Not decided in this meeting",
        ),
        _review("06T08:05", "withdraw", "human:dee@acme.com", withdraws="rej", fields=["as_admin"]),
        _review("07T11:30", "process_checked", "process:ci-bot"),
        _review("08T12:00", "confirm", "<erased>", note="Checked with the team."),
    ]
    server.answer = _decision(check_flags=[], reviews=reviews)
    assert _run("--history") == 0
    out = capsys.readouterr().out.split(f"content_sha256 {SHA}\n")[1]
    assert out == (
        "2026-03-04 14:02 UTC  confirmed       ana@acme.com (participant)\n"
        "2026-03-05 09:40 UTC  corrected       ben@acme.com  changed: outcome, alternatives\n"
        "    before: Keep the in-process cache at 64 MB\n"
        "    after:  (text no longer kept)\n"
        "2026-03-05 10:12 UTC  withdrew        ben@acme.com\n"
        "2026-03-06 08:00 UTC  marked wrong    cy@acme.com  reason: Not decided in this meeting\n"
        "2026-03-06 08:05 UTC  reopened        dee@acme.com (namespace admin)\n"
        "2026-03-07 11:30 UTC  checked         ci-bot (process)\n"
        "2026-03-08 12:00 UTC  confirmed       <erased>\n"
        "    note: Checked with the team.\n"
    )
    assert [c.get("include_reviews") for c in server.calls] == [True]


@pytest.mark.parametrize(
    ("extra", "dropped"),
    [
        ({"degraded": ["decision_trust: review_records_unread (TimeoutError)"]}, ()),
        ({"degraded": ["decision_trust: review_records_over_cap"]}, ()),
        # A server a release behind: no confirmation, and include_reviews ignored.
        ({"ignored_args": ["include_reviews"]}, ("confirmation",)),
    ],
)
def test_reviews_the_server_did_not_read_never_print_as_none(
    server: _Server,
    capsys: pytest.CaptureFixture[str],
    extra: dict[str, Any],
    dropped: tuple[str, ...],
) -> None:
    answer = {**_decision(check_flags=[]), **extra}
    for name in dropped:
        del answer[name]
    server.answer = answer
    assert _run("--history") == 0
    out = capsys.readouterr().out
    assert "From a meeting transcript · reviews could not be read\n" in out
    assert "unconfirmed" not in out
    assert out.endswith(f"content_sha256 {SHA}\nThe review history could not be read.\n")
    # A read with no records at all still says no one reviewed it: an empty history.
    server.answer = _decision(check_flags=[], reviews=[])
    assert _run("--history") == 0
    out = capsys.readouterr().out
    assert "· unconfirmed\n" in out and out.endswith(f"content_sha256 {SHA}\n")


def test_a_missing_or_other_row_exits_1(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.answer = {"found": False}
    assert _run() == 1
    assert "no decision" in capsys.readouterr().err
    server.answer = _decision(memory_type="semantic")
    assert _run() == 1


def test_the_command_keeps_no_actor_formatter_of_its_own() -> None:
    assert not hasattr(cli_review, "_actor_text")
    assert cli_review.actor_text.__module__ == "loom.cli_text"


def test_show_says_why_a_review_is_closed_in_the_servers_words(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    sentence = (
        "You aren't on this meeting's attendee list as ana@acme.com. Ask someone with "
        "write access to this namespace to confirm it."
    )
    server.answer = _decision(
        check_flags=[],
        review_actions=[],
        review_refusals={"confirm": "not_participant", "withdraw": "not_participant"},
        review_refusal_text={"confirm": sentence, "withdraw": sentence},
    )
    assert _run() == 0
    out = capsys.readouterr().out
    assert out.startswith(
        f"Decided Drop the Redis session cache.\nFrom a meeting transcript · unconfirmed\n"
        f"{sentence}\nQuote"
    )


# loom review confirm|withdraw


class _Stdin:
    """A terminal whose person answers `answer` ('' reads as end of input)."""

    def __init__(self, answer: str, *, tty: bool = True) -> None:
        self.answer, self.tty = answer, tty

    def isatty(self) -> bool:
        return self.tty

    def readline(self) -> str:
        return self.answer


def _act(*argv: str) -> int:
    return cli.main(["review", *argv[:1], MID, "--namespace", "eng", "--org", "acme", *argv[1:]])


def test_nothing_is_sent_without_apply(
    server: _Server, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin("", tty=False))
    assert _act("confirm", "--sha256", SHA, "--note", "matches the notes") == 0
    out = capsys.readouterr().out
    assert server.requests == []
    assert '"action": "confirm"' in out and SHA in out and "--apply" in out
    assert _act("withdraw") == 0
    assert server.requests == []


def test_the_saved_hash_is_sent_and_the_confirm_is_said_in_words(
    server: _Server,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin("", tty=False))
    saved = tmp_path / "d.json"
    other = "a" * 64
    saved.write_text(json.dumps({"memory_id": MID, "namespace": "eng", "content_sha256": other}))
    assert _act("confirm", "--from", str(saved), "--apply") == 0
    ((sent,),) = [server.reviews]
    assert (sent["action"], sent["if_match_sha256"], sent["namespace"]) == (
        "confirm",
        other,
        "eng",
    )
    out = capsys.readouterr().out
    assert out == "Confirmed by ana@acme.com (participant). 1 check flag marked as checked.\n"
    assert "human:" not in out
    server.reviewed = _reviewed(actor="process:ci-bot", participant=False, check_flags_reviewed=0)
    assert _act("confirm", "--sha256", SHA, "--apply") == 0
    assert capsys.readouterr().out == "Checked by ci-bot (process).\n"
    assert _act("withdraw", "--apply") == 0
    assert capsys.readouterr().out == (
        "Confirmation withdrawn. The decision's text stays as it is.\n"
    )
    withdraw = server.reviews[-1]
    assert (withdraw["namespace"], withdraw["memory_id"], withdraw["action"]) == (
        "eng",
        MID,
        "withdraw",
    )
    assert "if_match_sha256" not in withdraw and "note" not in withdraw
    assert server.calls == []  # no read: the hash was given


def test_a_refusal_prints_the_servers_message_and_reason(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.refusal = {
        "code": "AUTH_INSUFFICIENT",
        "message": "Confirming needs write access to this namespace.",
        "reason": "writer_required",
    }
    assert _act("confirm", "--sha256", SHA, "--apply") == 1
    err = capsys.readouterr().err
    assert "Confirming needs write access to this namespace. (writer_required)" in err


@pytest.mark.parametrize("answer", ["y\n", "Yes\n"])
def test_at_a_terminal_the_shown_hash_is_sent_after_a_yes(
    server: _Server,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    answer: str,
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin(answer))
    assert _act("confirm") == 0
    captured = capsys.readouterr()
    assert f"content_sha256 {SHA}\n" in captured.out
    assert "Send confirm for this text? [y/N] " in captured.err
    ((read,),) = [server.calls]
    assert read["memory_id"] == MID and "include_reviews" not in read
    ((sent,),) = [server.reviews]
    assert (sent["action"], sent["if_match_sha256"]) == ("confirm", SHA)


@pytest.mark.parametrize("answer", ["n\n", "\n", ""])
def test_at_a_terminal_anything_but_yes_sends_nothing(
    server: _Server,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    answer: str,
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin(answer))
    assert _act("confirm", "--apply") == 1
    assert "Nothing was sent." in capsys.readouterr().err
    assert server.reviews == [] and len(server.calls) == 1


def test_at_a_terminal_a_refused_read_exits_2_and_sends_nothing(
    server: _Server, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read before the question fails as `show`'s does: exit 2, not the 1 of a review
    the server refused."""
    monkeypatch.setattr("sys.stdin", _Stdin("y\n"))
    server.read_refusal = {
        "code": "AUTH_INSUFFICIENT",
        "message": "Needs viewer on eng.",
        "reason": "role",
    }
    assert _act("confirm") == 2
    assert "Needs viewer on eng. (role)" in capsys.readouterr().err
    assert server.reviews == []


def test_a_given_hash_at_a_terminal_reads_nothing_and_asks_nothing(
    server: _Server, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin("n\n"))
    given = "b" * 64
    assert _act("confirm", "--sha256", given) == 0
    assert server.requests == [] and "[y/N]" not in capsys.readouterr().err
    assert _act("confirm", "--sha256", given, "--apply") == 0
    assert server.calls == [] and server.reviews[0]["if_match_sha256"] == given


def test_off_a_terminal_a_confirm_needs_a_hash(
    server: _Server, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin", _Stdin("y\n", tty=False))
    assert _act("confirm", "--apply") == 2
    assert "needs --sha256 or --from FILE off a terminal" in capsys.readouterr().err
    assert server.requests == []


async def test_the_sdk_takes_only_confirm_and_withdraw() -> None:
    client = DecisionClient(agent=None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        await client.review(MID, "correct")  # type: ignore[arg-type]
