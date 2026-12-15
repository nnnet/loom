"""`loom definitions` (the Python SDK's command): `disputes` prints the names whose
definitions differ, `allow` and `confirm` record a decision about two of them under the
hashes that were read, and `withdraw` removes a recorded decision.

These tests fail when a decision is sent without `--apply` or with a hash this run read,
when the two ids go out in another order than the dispute's, when a write is sent after
a read the server did not filter by the name or that found no dispute, when a decision
the server did not record, or recorded by key alone, exits 0, when a refusal for a
changed text is sent again or prints the current hash, when `withdraw` reaches a pair the
dispute read does not list, when a stored control character reaches the terminal, and
when the printed command does not run.
"""

from __future__ import annotations

import json
import shlex
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_definitions, cli_proposals

from server.cli.login import SDK_COMMANDS
from server.memory.api.models_conflicts import (
    ConflictsAllowlistRemoveInput,
    ConflictsAllowlistRemoveOutput,
    ConflictsResolveInput,
    ConflictsResolveOutput,
)
from server.memory.api.models_lifecycle import (
    DefinitionClaim,
    DefinitionClaimReport,
    DefinitionConfirmation,
    DefinitionDispute,
    DefinitionException,
    MemoryDefinitionsDisputesInput,
    MemoryDefinitionsDisputesOutput,
)
from tests.unit.cli_commands import parsed
from tests.unit.clock_fake import ManualClock
from tests.unit.test_cli_curator import _wired

NOW = datetime(2027, 1, 15, 12, tzinfo=UTC).timestamp()
BEARER = "private-admin-bearer"
SCOPE = {"org": "acme", "namespace": "team"}
# What the session stamps on every call.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
READ, RESOLVE, REMOVE = (
    cli_definitions.DISPUTES_OP,
    cli_definitions.RESOLVE_OP,
    cli_definitions.REMOVE_OP,
)
HINT = "dry run: nothing was sent; re-run with --apply to send it"
EU, US = "definition/refund-window-eu", "definition/refund-window-us"
EU_ID, US_ID = "0190a8f2-0000-7000-8000-00000000000a", "0190a8f2-0000-7000-8000-00000000000b"
EU_SHA, US_SHA = "a" * 64, "b" * 64
EU_TEXT = "Customers in the EU return goods within 30 days.\nNo fee applies."
US_TEXT = "Customers in the US return goods within 14 days."
WHY = "Each region keeps its own window."
HASH_FIELDS = ["approved_sha256", "peer_approved_sha256"]


def _claim(key: str, memory_id: str, sha256: str, **more: Any) -> dict[str, Any]:
    fields = {"version": 1, "term": "Refund window", **more}
    claim = DefinitionClaim(memory_key=key, memory_id=memory_id, content_sha256=sha256, **fields)
    return claim.model_dump(mode="json")


def _eu(**more: Any) -> dict[str, Any]:
    fields = {
        "aliases": ["RW"],
        "body": EU_TEXT,
        "applies_to": {"team": "eu", "effective_from": "2027-01-01", "note": "EU policy"},
        "actor": "human:ann",
        "source_class": "imported",
        "source_resource_id": "doc://policies/refunds-eu",
        **more,
    }
    return _claim(EU, EU_ID, EU_SHA, **fields)


def _us(**more: Any) -> dict[str, Any]:
    return _claim(US, US_ID, US_SHA, **{"body": US_TEXT, "actor": "human:bo", **more})


def _allowed(a: str = EU, b: str = US, *, current: bool = True) -> dict[str, Any]:
    record = DefinitionException(
        memory_key_a=a,
        memory_key_b=b,
        allowed_at=datetime(2027, 1, 10, 9),
        allowed_by="human:bo",
        reason=WHY,
        current=current,
    )
    return record.model_dump(mode="json")


def _confirmed(a: str, b: str, *, current: bool = True, reason: str = "") -> dict[str, Any]:
    record = DefinitionConfirmation(
        memory_key_a=a,
        memory_key_b=b,
        confirmed_at=datetime(2027, 1, 11, 9),
        confirmed_by="human:bo",
        reason=reason or "They disagree on the period.",
        current=current,
    )
    return record.model_dump(mode="json")


def _dispute(*claims: dict[str, Any], names: tuple[str, ...] = (), **more: Any) -> dict[str, Any]:
    held = list(claims) or [_eu(), _us()]
    dispute = DefinitionDispute(names=list(names) or ["refund window", "rw"], claims=held, **more)
    return dispute.model_dump(mode="json")


class _Refused(Exception):
    def __init__(self, status: int, detail: dict[str, Any]) -> None:
        self.status, self.detail = status, detail


class _Server:
    """A deployment's dispute read and the two operations that record and withdraw a
    decision. Each body is read through the operation's input model and kept without the
    session's own identity, and each answer is its output model's. `refusals` refuses
    one operation while the others are served, `lacks` names fields this deployment
    serves a call without and reports as ignored, `extra` lays keys over one operation's
    answer, and `raw` is a dispute read answered as given: the answer of an older build.
    A decision whose hashes are not the ones held for the two ids is refused 409."""

    def __init__(self, disputes: list[dict[str, Any]] | None = None, **read: Any) -> None:
        self.disputes = disputes or []
        self.read = {"compared": 4, "skipped": 0, "capped": False, **read}
        self.raw: dict[str, Any] | None = None
        self.refusals: dict[str, tuple[int, dict[str, Any]]] = {}
        self.lacks: set[str] = set()
        self.extra: dict[str, dict[str, Any]] = {}
        self.resolved = True
        self.removed = True
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _read(self, body: dict[str, Any]) -> dict[str, Any]:
        asked = MemoryDefinitionsDisputesInput.model_validate(body)
        if self.raw is not None:
            return self.raw
        held = self.disputes
        if asked.term is not None:
            # Compared as names are: case and spacing folded.
            name = " ".join(asked.term.casefold().split())
            held = [d for d in held if name in d["names"]]
        answer = MemoryDefinitionsDisputesOutput(
            disputes=[DefinitionDispute(**d) for d in held], **self.read
        )
        return answer.model_dump(mode="json")

    def _resolve(self, body: dict[str, Any]) -> dict[str, Any]:
        asked = ConflictsResolveInput.model_validate(body)
        held = {c["memory_id"]: c["content_sha256"] for d in self.disputes for c in d["claims"]}
        current = (held[asked.memory_id], held[str(asked.peer_id)])
        by_hash = not set(HASH_FIELDS) & self.lacks
        if by_hash and (asked.approved_sha256, asked.peer_approved_sha256) != current:
            changed = {"code": "PRECONDITION_FAILED", "message": "not the hashes"}
            names = ("current_sha256", "peer_current_sha256")
            raise _Refused(409, {**changed, **dict(zip(names, current, strict=True))})
        answer = ConflictsResolveOutput(
            resolved=self.resolved,
            decision=asked.decision,
            affected_memory_ids=[],
            resolved_at=datetime(2027, 1, 15, 12) if self.resolved else None,
        )
        return answer.model_dump(mode="json")

    def _answer(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == READ:
            return self._read(body)
        if op == RESOLVE:
            return self._resolve(body)
        assert op == REMOVE, op
        ConflictsAllowlistRemoveInput.model_validate(body)
        return ConflictsAllowlistRemoveOutput(removed=self.removed).model_dump(mode="json")

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        # The session's own identity rides every call; the rest is what the command sent.
        session = {name: body.pop(name) for name in SESSION}
        assert session == SESSION, session
        self.calls.append((op, body))
        if op in self.refusals:
            status, detail = self.refusals[op]
            return httpx.Response(status, json={"detail": detail})
        # As the transport does: a field the op did not use is named beside its answer.
        ignored = sorted(self.lacks & set(body))
        served = {name: value for name, value in body.items() if name not in ignored}
        try:
            answer = self._answer(op, served)
        except _Refused as refused:
            return httpx.Response(refused.status, json={"detail": refused.detail})
        noted = {"ignored_args": ignored} if ignored else {}
        return httpx.Response(200, json={**answer, **noted, **self.extra.get(op, {})})


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_proposals.time, "time", ManualClock(NOW).time)


def _run(capsys: pytest.CaptureFixture[str], *args: str, prog: str = "") -> tuple[int, str, str]:
    """Run `loom definitions <args> --namespace team --org acme`."""
    argv = ["definitions", *args, "--namespace", "team", "--org", "acme"]
    code = cli.main(argv, prog=prog) if prog else cli.main(argv)
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _decide(action: str = "allow", *more: str, name: str = "refund window") -> tuple[str, ...]:
    return (action, name, "--reason", WHY, *more)


APPLY = ("--sha256", EU_SHA, "--peer-sha256", US_SHA, "--apply")
# The lines of the two definitions of the refund window, as a read of that name prints them.
EU_LINES = [
    f"  {EU}",
    f"    memory id   {EU_ID}",
    f"    sha256      {EU_SHA}",
    "    names       Refund window, RW",
    "    written by  human:ann (imported)",
    "    source      doc://policies/refunds-eu",
    "    applies to  team eu, from 2027-01-01",
    "    note        EU policy",
]
US_LINES = [
    f"  {US}",
    f"    memory id   {US_ID}",
    f"    sha256      {US_SHA}",
    "    names       Refund window",
    "    written by  human:bo",
    "    applies to  not declared",
]
EU_TEXT_LINES = [
    "    text",
    "      Customers in the EU return goods within 30 days.",
    "      No fee applies.",
]
US_TEXT_LINES = ["    text", "      Customers in the US return goods within 14 days."]
ALLOWED_LINE = (
    f"allowed     {EU} and {US}  current  by human:bo  2027-01-10T09:00:00 (5d ago)  {WHY}"
)


def test_the_command_is_in_both_command_lists_and_has_no_list_action(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    families = [name for name, _ in cli.FAMILIES]
    assert families.index("definitions") > families.index("agent-use")
    assert ("definitions", cli_definitions) in cli.FAMILIES and "definitions" in cli.COMMANDS
    listed = list(SDK_COMMANDS)
    assert listed.index("definitions") > listed.index("agent-use")
    assert len(SDK_COMMANDS["definitions"]) <= 200
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    for argv in (("list",), ("disputes", "term=sla")):
        with pytest.raises(SystemExit) as refused:
            _run(capsys, *argv)
        assert refused.value.code == 2
    assert "unrecognized arguments: term=sla" in capsys.readouterr().err
    assert server.calls == []
    # What stands in for a list is named where a reader looks for one.
    doc = " ".join((cli_definitions.__doc__ or "").split())
    assert "loom history list --definitions" in doc and "loom call memory.definitions.list" in doc


def test_disputes_prints_each_name_with_its_state_claims_and_records(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    hostile = "definition/tier\x1b[2J"
    disputes = [
        _dispute(),
        _dispute(
            _claim("definition/sla-a", "id-sla-a", "c" * 64, term="SLA"),
            _claim("definition/sla-b", "id-sla-b", "d" * 64, term="SLA"),
            names=("sla",),
            state="allowed",
            exceptions=[_allowed("definition/sla-a", "definition/sla-b")],
        ),
        _dispute(
            _claim("definition/tier", "id-tier-a", "e" * 64, term="Tier"),
            _claim(hostile, "id-tier-b", "f" * 64, term="Tier"),
            names=("tier",),
            confirmations=[
                _confirmed("definition/tier", hostile, current=False, reason="They differ\non it.")
            ],
        ),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(disputes))
    code, out, err = _run(capsys, "disputes")
    assert (code, err) == (0, "")
    assert server.calls == [(READ, SCOPE)]
    assert out.split("\n") == [
        "refund window, rw  suspected",
        *EU_LINES,
        *US_LINES,
        "sla  allowed",
        "  definition/sla-a",
        "    memory id   id-sla-a",
        f"    sha256      {'c' * 64}",
        "    names       SLA",
        "    applies to  not declared",
        "  definition/sla-b",
        "    memory id   id-sla-b",
        f"    sha256      {'d' * 64}",
        "    names       SLA",
        "    applies to  not declared",
        "  allowed     definition/sla-a and definition/sla-b  current  by human:bo"
        f"  2027-01-10T09:00:00 (5d ago)  {WHY}",
        "tier  suspected",
        "  definition/tier",
        "    memory id   id-tier-a",
        f"    sha256      {'e' * 64}",
        "    names       Tier",
        "    applies to  not declared",
        "  definition/tier\\x1b[2J",
        "    memory id   id-tier-b",
        f"    sha256      {'f' * 64}",
        "    names       Tier",
        "    applies to  not declared",
        "  confirmed   definition/tier and definition/tier\\x1b[2J  not current  by human:bo"
        "  2027-01-11T09:00:00 (4d ago)  They differ\\non it.",
        "names with definitions that differ: 3; definitions compared: 4",
        "",
    ]
    # A listing of the whole namespace prints no definition's text.
    assert "30 days" not in out and "    text" not in out and "\x1b" not in out


def test_disputes_of_one_name_sends_the_term_and_prints_each_text(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = DefinitionClaimReport(
        report_id="rep-1", kind="incorrect", state="open", updated_at=datetime(2027, 1, 14, 9)
    )
    reported = _eu(reports=[report.model_dump(mode="json")], reports_incomplete=True)
    whole = _us(body=None, applies_to={}, applies_to_invalid=True)
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(reported, whole)]))
    code, out, err = _run(capsys, "disputes", "--term", "Refund  Window")
    assert (code, err) == (0, "")
    # The name goes out as typed: the server folds case and spacing.
    assert server.calls == [(READ, {**SCOPE, "term": "Refund  Window"})]
    assert out.split("\n") == [
        "refund window, rw  suspected",
        *EU_LINES,
        "    reports     rep-1 incorrect open; more not listed",
        *EU_TEXT_LINES,
        *US_LINES[:5],
        "    applies to  scope not valid",
        "    text        none: it has no text field and is compared by its whole value"
        f" (loom call memory.get_by_id memory_id={US_ID} --org acme)",
        "names with definitions that differ: 1; definitions compared: 4",
        "",
    ]


def test_the_call_that_reads_a_value_with_no_text_carries_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom call memory.get_by_id` printed for a definition compared by
    its whole value leaves out the `--org` and `--server` the run was given, in the
    listing of a name or in the plan of a decision: copied, it reads in the default org
    on the default server. Fails too when a run given neither prints one."""
    _wired(monkeypatch, tmp_path, _Server([_dispute(_eu(), _us(body=None))]))
    for argv in (("disputes", "--term", "refund window"), _decide()):
        code, out, _ = _run(capsys, *argv, "--server", "https://loom.example")
        (line,) = (row for row in out.split("\n") if "memory.get_by_id" in row)
        read = parsed(line.rpartition("(")[2].removesuffix(")"))
        assert code == 0, argv
        assert (read.target, read.body) == ("memory.get_by_id", {"memory_id": US_ID})
        assert (read.org, read.server, read.profile) == ("acme", "https://loom.example", None)
    # A run given no session option.
    listing = ["definitions", "disputes", "--term", "refund window", "--namespace", "team"]
    assert cli.main(listing) == 0
    assert f" (loom call memory.get_by_id memory_id={US_ID})\n" in capsys.readouterr().out


def test_disputes_says_what_was_not_compared(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    partial = {"skipped": 2, "capped": True, "unread_names": ["sla", "tier"]}
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()], reports_unread=True, **partial))
    skipped = (
        "2 definitions not compared: no valid term or aliases, names too long to compare, a "
        "high sensitivity label, or a change during the read."
    )
    unread = "Not compared, too much text to read at once: sla, tier."
    code, out, err = _run(capsys, "disputes")
    assert (code, err) == (0, "")
    assert out.split("\n")[-6:] == [
        "names with definitions that differ: 1; definitions compared: 4",
        "More definitions exist than were compared.",
        skipped,
        f"{unread} Read one with --term.",
        "The reports on these definitions could not be read.",
        "",
    ]
    # A read of one name is already the read the hint names.
    code, out, err = _run(capsys, "disputes", "--term", "rw")
    assert (code, err) == (0, "") and out.split("\n")[-3] == unread
    # No dispute: the sentence of the whole namespace, and the one of the name asked for.
    server.disputes, server.read = [], {"compared": 7, "skipped": 1, "capped": False}
    code, out, err = _run(capsys, "disputes")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "No name has definitions that differ, among 7 compared.",
        skipped.replace("2 definitions", "1 definition"),
        "",
    ]
    code, out, err = _run(capsys, "disputes", "--term", "SLA")
    assert (code, err) == (0, "")
    assert out.split("\n")[0] == 'No definitions of "SLA" differ.'
    # A name whose definitions were not read is not said to hold none that differ.
    server.read["unread_names"] = ["sla"]
    code, out, err = _run(capsys, "disputes", "--term", "SLA")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        skipped.replace("2 definitions", "1 definition"),
        "Not compared, too much text to read at once: sla.",
        "",
    ]


def test_an_answer_of_an_older_build_prints_without_the_missing_lines(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    held = ("memory_key", "memory_id", "content_sha256", "term")
    claims = [{name: claim[name] for name in held} for claim in (_eu(), _us())]
    server.raw = {"disputes": [{"names": ["refund window"], "claims": claims}], "compared": 2}
    code, out, err = _run(capsys, "disputes")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "refund window  suspected",
        *EU_LINES[:3],
        "    names       Refund window",
        "    applies to  not declared",
        *US_LINES[:4],
        "    applies to  not declared",
        "names with definitions that differ: 1; definitions compared: 2",
        "",
    ]


def test_disputes_json_is_the_answer_and_notes_go_to_standard_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    server.extra[READ] = {"degraded": ["reports: not read"]}
    code, out, err = _run(capsys, "disputes", "--json")
    assert (code, err) == (0, "")
    answer = json.loads(out)
    assert answer["disputes"] == [_dispute()] and answer["degraded"] == ["reports: not read"]
    code, out, err = _run(capsys, "disputes")
    assert code == 0 and err == "degraded: reports: not read\n" and "degraded" not in out
    # A server that did not filter by the name lists every dispute: none is said to be
    # the name's, and the field is named on standard error.
    server.lacks, server.disputes, server.extra = {"term"}, [], {}
    code, out, err = _run(capsys, "disputes", "--term", "sla")
    assert code == 0 and err == "not applied by the server: term\n"
    assert out == "No name has definitions that differ, among 4 compared.\n"


def test_an_answer_the_server_did_not_filter_prints_as_the_namespace_listing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--term` alone decides that texts are printed: an answer the server did
    not filter by the name holds every dispute of the namespace, and that listing
    prints no definition's text."""
    other = _dispute(
        _claim("definition/sla-a", "id-sla-a", "c" * 64, term="SLA", body="Four hours."),
        _claim("definition/sla-b", "id-sla-b", "d" * 64, term="SLA", body="Eight hours."),
        names=("sla",),
    )
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(), other]))
    code, filtered, err = _run(capsys, "disputes", "--term", "rw")
    assert (code, err) == (0, "")
    assert "      No fee applies." in filtered.split("\n") and "definition/sla-a" not in filtered
    server.lacks = {"term"}
    code, out, err = _run(capsys, "disputes", "--term", "rw")
    assert code == 0 and err == "not applied by the server: term\n"
    code, listing, _ = _run(capsys, "disputes")
    assert out == listing and "definition/sla-a" in out
    assert "    text" not in out and "Four hours." not in out and "No fee applies." not in out
    assert out.split("\n")[-2] == "names with definitions that differ: 2; definitions compared: 4"


def test_allow_without_apply_prints_both_texts_both_hashes_and_the_command(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(
        monkeypatch, tmp_path, _Server([_dispute(exceptions=[_allowed(current=False)])])
    )
    code, out, err = _run(capsys, *_decide())
    assert (code, err) == (0, "")
    assert server.calls == [(READ, {**SCOPE, "term": "refund window"})]
    lines = out.split("\n")
    assert lines[:-2] == [
        "would allow both definitions of refund window, rw (suspected) in team",
        *EU_LINES,
        *EU_TEXT_LINES,
        *US_LINES,
        *US_TEXT_LINES,
        "  " + ALLOWED_LINE.replace("  current", "  not current"),
        f"  reason      {WHY}",
        "nothing was sent. To record it for these two texts, run:",
    ]
    assert lines[-2].startswith("  ") and lines[-1] == ""
    assert shlex.split(lines[-2]) == [
        *("python", "-m", "loom", "definitions", "allow", "refund window"),
        *("--namespace", "team", "--org", "acme", "--keys", EU, US, "--reason", WHY),
        *APPLY,
    ]
    assert HINT not in out


def test_confirm_without_apply_prints_the_command_of_a_confirm(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    code, out, err = _run(capsys, *_decide("confirm", "--server", "http://example.invalid"))
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[0] == (
        "would confirm that the definitions of refund window, rw disagree (suspected) in team"
    )
    assert shlex.split(lines[-2])[3:6] == ["definitions", "confirm", "refund window"]
    assert "--server http://example.invalid --keys" in lines[-2] and "--profile" not in lines[-2]
    assert server.ops() == [READ]


def test_a_dry_run_names_a_hash_flag_that_is_not_the_hash_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    stale = "0" * 64
    code, out, err = _run(capsys, *_decide("allow", "--sha256", EU_SHA, "--peer-sha256", stale))
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[-4:-2] == [
        f"--peer-sha256 is not the hash of {US} as it reads now",
        "nothing was sent. To record it for these two texts, run:",
    ]
    assert "--sha256 is not" not in out.replace("--peer-sha256 is not", "")
    # The command printed carries the hashes read, not the flag's.
    assert stale not in lines[-2] and shlex.split(lines[-2])[-5:] == list(APPLY)
    code, out, err = _run(capsys, *_decide("allow", "--sha256", stale))
    assert f"--sha256 is not the hash of {EU} as it reads now" in out.split("\n")
    assert server.ops() == [READ, READ]


def test_a_dry_run_with_json_prints_the_read_and_sends_no_write(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    code, out, err = _run(capsys, *_decide("allow", "--sha256", "0" * 64, "--json"))
    assert code == 0 and json.loads(out)["disputes"] == [_dispute()]
    said = err.split("\n")
    assert said[:2] == [
        f"--sha256 is not the hash of {EU} as it reads now",
        "nothing was sent. To record it for these two texts, run:",
    ]
    assert shlex.split(said[2])[-5:] == list(APPLY) and said[3:] == [""]
    assert server.ops() == [READ]


@pytest.mark.parametrize(
    ("action", "said"),
    [
        (
            "allow",
            f"allowed: {EU} and {US} both apply as they read now. An edit to either ends "
            "the decision.\n",
        ),
        (
            "confirm",
            f"confirmed: {EU} and {US} disagree as they read now. Nothing is settled, and an "
            "edit to either ends the record.\n",
        ),
    ],
)
def test_the_printed_command_records_the_decision(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
    said: str,
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    code, out, err = _run(capsys, *_decide(action), prog="loom")
    assert (code, err) == (0, "")
    words = shlex.split(out.split("\n")[-2])
    # The family is two words a shell runs, not one quoted string.
    assert words[:3] == ["loom", "definitions", action]
    code = cli.main(words[1:], prog="loom")
    printed = capsys.readouterr()
    assert (code, printed.out, printed.err) == (0, said, "")
    assert server.calls[1:] == [
        (READ, {**SCOPE, "term": "refund window"}),
        (
            RESOLVE,
            {
                **SCOPE,
                "memory_id": EU_ID,
                "peer_id": US_ID,
                "decision": action,
                "reason": WHY,
                "approved_sha256": EU_SHA,
                "peer_approved_sha256": US_SHA,
            },
        ),
    ]


def test_apply_sends_the_hashes_of_the_flags_and_a_changed_definition_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # The definition was edited after its hash was read.
    edited = "9" * 64
    held = _dispute(_eu(), {**_us(), "content_sha256": edited})
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out) == (1, "")
    assert err.split("\n") == [
        "loom definitions allow: a definition changed after it was read, so nothing was "
        "recorded. Read the name again and decide on the text as it reads now:",
        "  python -m loom definitions disputes --namespace team --term 'refund window' --org acme",
        "",
    ]
    # The write carries the hashes the flags name, not the ones this run read, is sent
    # once, and the current hash is printed nowhere: an approval is of text that was read.
    assert server.ops() == [READ, RESOLVE]
    sent = server.calls[1][1]
    assert (sent["approved_sha256"], sent["peer_approved_sha256"]) == (EU_SHA, US_SHA)
    assert edited not in out + err


def test_apply_without_both_hashes_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    for hashes in ((), ("--sha256", EU_SHA), ("--peer-sha256", US_SHA)):
        for action in ("allow", "confirm"):
            code, out, err = _run(capsys, *_decide(action, *hashes, "--apply"))
            assert (code, out) == (2, "")
            assert err == (
                f"loom definitions {action}: --apply needs --sha256 and --peer-sha256, the "
                "hashes of the two texts you read; run the command without --apply to print "
                "them\n"
            )
    assert server.calls == []


def test_a_name_with_more_than_two_definitions_needs_keys(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    uk, uk_sha = "definition/refund-window-uk", "c" * 64
    third = _claim(uk, "id-uk", uk_sha, body="Within 28 days.")
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(_eu(), third, _us())]))
    code, out, err = _run(capsys, *_decide())
    assert (code, out) == (2, "")
    assert err == (
        'loom definitions allow: 3 definitions hold "refund window"; name two with --keys: '
        f"{EU}, {uk}, {US}\n"
    )
    assert server.ops() == [READ]
    # The keys choose the pair and never its order: the ids and the hashes go out in the
    # dispute's order.
    hashes = ("--sha256", uk_sha, "--peer-sha256", US_SHA, "--apply")
    code, out, err = _run(capsys, *_decide("allow", "--keys", US, uk, *hashes))
    assert (code, err) == (0, "") and out.startswith(f"allowed: {uk} and {US} both apply")
    sent = server.calls[-1][1]
    assert (sent["memory_id"], sent["peer_id"]) == ("id-uk", US_ID)
    assert (sent["approved_sha256"], sent["peer_approved_sha256"]) == (uk_sha, US_SHA)
    # The dry run prints the pair in the dispute's order too.
    code, out, err = _run(capsys, *_decide("allow", "--keys", US, uk))
    assert f"--keys {uk} {US} --reason" in out.split("\n")[-2] and EU not in out
    server.calls.clear()
    code, out, err = _run(capsys, *_decide("allow", "--keys", EU, "definition/other"))
    assert (code, out) == (2, "")
    assert err == (
        "loom definitions allow: definition/other is not one of the definitions that hold "
        f'"refund window": {EU}, {uk}, {US}\n'
    )
    assert server.ops() == [READ]
    server.calls.clear()
    for action in ("allow", "withdraw"):
        code, out, err = _run(capsys, *_decide(action, "--keys", EU, EU))
        assert (code, out) == (2, "")
        assert err == f"loom definitions {action}: --keys names two different keys\n"
    assert server.calls == []


def test_a_name_whose_definitions_do_not_differ_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out) == (1, "")
    assert err == 'loom definitions allow: no definitions of "refund window" differ in team\n'
    server.read["unread_names"] = ["refund window"]
    code, out, err = _run(capsys, *_decide("confirm", *APPLY))
    assert (code, out) == (1, "")
    assert err == (
        'loom definitions confirm: the definitions of "refund window" hold more text than '
        "one read takes and were not compared\n"
    )
    # An answer the server did not filter by the name lists other names' disputes first:
    # its first dispute is not the one named, so nothing is decided on it.
    server.disputes, server.lacks = [_dispute(names=("sla",)), _dispute()], {"term"}
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out) == (1, "")
    assert err == (
        "loom definitions allow: the server did not apply the name filter, so the "
        'definitions of "refund window" cannot be told from the others. Nothing was sent.\n'
    )
    assert server.ops() == [READ, READ, READ]


def test_a_decision_the_server_did_not_record_exits_1_with_the_causes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    server.resolved = False
    said = (
        "loom definitions allow: not recorded. A definition is gone, the two were once "
        "marked as a conflict, your token holds no admin role of its own on team, or this "
        "server records the decision for conflicting memories only. After a conflict, "
        "declare what each applies to, or edit or delete one.\n"
    )
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out, err) == (1, "", said)
    code, out, err = _run(capsys, *_decide("allow", *APPLY, "--json"))
    assert (code, err) == (1, said)
    assert json.loads(out)["resolved"] is False
    assert server.ops() == [READ, RESOLVE] * 2


def test_an_allow_the_server_took_as_a_conflict_is_not_reported_as_recorded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    server.lacks = set(HASH_FIELDS)
    said = (
        "loom definitions allow: the server did not read the hashes: it settled a conflict "
        "that marks the two memories and stored an exception by key, which holds for any "
        "text until it is removed."
    )
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out) == (1, "")
    assert err.split("\n") == [
        said,
        "not applied by the server: approved_sha256, peer_approved_sha256",
        "",
    ]
    code, out, err = _run(capsys, *_decide("allow", *APPLY, "--json"))
    assert (code, err) == (1, said + "\n")
    answer = json.loads(out)
    assert answer["resolved"] is True and answer["ignored_args"] == HASH_FIELDS


def test_a_refusal_prints_the_servers_code_and_reason(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    person = {
        "code": "AUTH_INSUFFICIENT",
        "message": "a person decides",
        "reason": "review_required",
    }
    server.refusals[RESOLVE] = (403, person)
    code, out, err = _run(capsys, *_decide("confirm", *APPLY))
    assert (code, out) == (1, "")
    assert err.splitlines() == [
        "loom definitions: [AUTH_INSUFFICIENT] a person decides",
        "  reason: review_required",
    ]
    same = {"code": "VALIDATION_FAILED", "message": "the two definitions say the same"}
    server.refusals[RESOLVE] = (422, same)
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out) == (1, "")
    assert err == "loom definitions: [VALIDATION_FAILED] the two definitions say the same\n"
    # A 409 with another code is the server's own line: only the hash check is a change
    # of the text.
    server.refusals[RESOLVE] = (409, {"code": "DEFINITION_NAME_TAKEN", "message": "taken"})
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out, err) == (1, "", "loom definitions: [DEFINITION_NAME_TAKEN] taken\n")
    server.refusals = {REMOVE: (403, {"code": "AUTH_INSUFFICIENT", "message": "admin only"})}
    server.disputes = [_dispute(exceptions=[_allowed()])]
    code, out, err = _run(capsys, "withdraw", "rw", "--reason", "Changed.", "--apply")
    assert (code, out) == (1, "") and err == "loom definitions: [AUTH_INSUFFICIENT] admin only\n"
    assert BEARER not in err


def test_a_server_without_the_dispute_read_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(exceptions=[_allowed()])]))
    server.refusals[READ] = (404, {"code": "RESOURCE_NOT_FOUND", "message": "no such operation"})
    said = "loom definitions: [RESOURCE_NOT_FOUND] no such operation\n"
    code, out, err = _run(capsys, *_decide("allow", *APPLY))
    assert (code, out, err) == (1, "", said)
    code, out, err = _run(capsys, *_decide("withdraw", "--apply"))
    assert (code, out, err) == (1, "", said)
    assert server.ops() == [READ, READ]


def test_withdraw_is_a_dry_run_that_names_the_record(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(exceptions=[_allowed()])]))
    code, out, err = _run(capsys, "withdraw", "RW", "--reason", "The EU text changed.")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"would withdraw: {ALLOWED_LINE}",
        "  reason      The EU text changed.",
        "The name needs review again once it is withdrawn.",
        HINT,
        "",
    ]
    code, out, err = _run(capsys, "withdraw", "RW", "--reason", "The EU text changed.", "--json")
    assert (code, err) == (0, HINT + "\n")
    assert json.loads(out)["disputes"][0]["exceptions"] == [_allowed()]
    # A record that no longer counts changes nothing of the name's state when it goes.
    server.disputes = [_dispute(exceptions=[_allowed(current=False)])]
    code, out, err = _run(capsys, "withdraw", "RW", "--reason", "The EU text changed.")
    assert (code, err) == (0, "") and "needs review" not in out and "not current" in out
    assert server.calls == [(READ, {**SCOPE, "term": "RW"})] * 3


@pytest.mark.parametrize("kind", ["allowed", "confirmed"])
def test_withdraw_apply_removes_the_pair_with_the_reason(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    records = (
        {"exceptions": [_allowed()]}
        if kind == "allowed"
        else {"confirmations": [_confirmed(EU, US)]}
    )
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(**records)]))
    code, out, err = _run(capsys, "withdraw", "rw", "--reason", "The EU text changed.", "--apply")
    assert (code, err) == (0, "")
    assert out == f"withdrawn: the {kind} record of {EU} and {US}\n"
    removed = {**SCOPE, "memory_key_a": EU, "memory_key_b": US, "reason": "The EU text changed."}
    assert server.calls == [(READ, {**SCOPE, "term": "rw"}), (REMOVE, removed)]
    code, out, err = _run(capsys, "withdraw", "rw", "--reason", "x", "--apply", "--json")
    assert (code, err) == (0, "") and json.loads(out) == {"removed": True}


def test_withdraw_needs_keys_among_several_records_and_takes_them_in_either_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    uk = "definition/refund-window-uk"
    held = _dispute(
        _eu(),
        _claim(uk, "id-uk", "c" * 64),
        _us(),
        exceptions=[_allowed()],
        confirmations=[_confirmed(EU, uk)],
    )
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, *_decide("withdraw", "--apply"))
    assert (code, out) == (2, "")
    assert err == (
        'loom definitions withdraw: 2 decisions are recorded for "refund window"; name one '
        f"pair with --keys: {EU} {US} (allowed); {EU} {uk} (confirmed)\n"
    )
    # The pair is found in either order and removed by the keys as the record names them.
    code, out, err = _run(capsys, *_decide("withdraw", "--keys", uk, EU, "--apply"))
    assert (code, err) == (0, "")
    assert out == f"withdrawn: the confirmed record of {EU} and {uk}\n"
    assert server.calls[-1] == (
        REMOVE,
        {**SCOPE, "memory_key_a": EU, "memory_key_b": uk, "reason": WHY},
    )
    # Two definitions of the name that no record joins: nothing is removed by their keys.
    server.calls.clear()
    code, out, err = _run(capsys, *_decide("withdraw", "--keys", US, uk, "--apply"))
    assert (code, out) == (2, "")
    assert err == f"loom definitions withdraw: no decision is recorded for {US} and {uk}\n"
    assert server.ops() == [READ]


def test_withdraw_with_no_record_and_a_pair_that_is_gone_exit_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    code, out, err = _run(capsys, *_decide("withdraw", "--apply"))
    assert (code, out) == (1, "")
    assert err == (
        'loom definitions withdraw: no decision is recorded for the definitions of "refund window"\n'
    )
    assert server.ops() == [READ]
    # The record was there at the read and gone at the write.
    server.disputes, server.removed = [_dispute(exceptions=[_allowed()])], False
    code, out, err = _run(capsys, *_decide("withdraw", "--apply"))
    assert (code, out) == (1, "")
    assert err == (
        f"loom definitions withdraw: no live record joins {EU} and {US}; nothing was withdrawn\n"
    )
    code, out, err = _run(capsys, *_decide("withdraw", "--apply", "--json"))
    assert code == 1 and json.loads(out) == {"removed": False}
    # A name no dispute holds: the line names the call that removes a pair by its keys,
    # in the namespace given.
    server.calls.clear()
    code, out, err = _run(capsys, *_decide("withdraw", "--apply", name="sla"))
    assert (code, out) == (1, "")
    assert err == (
        'loom definitions withdraw: no definitions of "sla" differ in team; a pair is removed '
        "by its keys with: loom call conflicts.allowlist_remove memory_key_a=<key> "
        "memory_key_b=<key> --namespace team --org acme\n"
    )
    assert server.ops() == [READ]


def test_the_call_that_removes_a_pair_by_its_keys_carries_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom call conflicts.allowlist_remove` a withdraw names leaves out
    the `--org` and `--server` the withdraw was given: copied, it removes a pair in the
    org and on the server of the default session. Fails too when a withdraw given
    neither prints one."""
    _wired(monkeypatch, tmp_path, _Server([_dispute()]))
    flags = ("--apply", "--server", "https://loom.example")
    _, _, err = _run(capsys, *_decide("withdraw", *flags, name="sla"))
    line = err.strip().partition("with: ")[2]
    assert line.endswith(" --namespace team --org acme --server https://loom.example")
    # `<key>` stands for a key the reader names.
    call = parsed(line.replace("<key>", "k"))
    assert (call.target, call.namespace) == ("conflicts.allowlist_remove", "team")
    assert call.body["memory_key_a"] == call.body["memory_key_b"] == "k"
    assert (call.org, call.server, call.profile) == ("acme", "https://loom.example", None)
    # A run given no session option.
    withdraw = _decide("withdraw", "--apply", name="sla")
    assert cli.main(["definitions", *withdraw, "--namespace", "team"]) == 1
    assert capsys.readouterr().err.endswith(
        " memory_key_a=<key> memory_key_b=<key> --namespace team\n"
    )


def test_a_reason_is_one_line_of_words(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_dispute(exceptions=[_allowed()])]))
    for action in ("allow", "confirm", "withdraw"):
        for reason in ("  ", "Two\nlines.", "A bell\x07."):
            with pytest.raises(SystemExit) as refused:
                _run(capsys, action, "rw", "--reason", reason)
            assert refused.value.code == 2
            assert "say why, on one line" in capsys.readouterr().err
        # A write names its reason, also on a dry run.
        with pytest.raises(SystemExit) as refused:
            _run(capsys, action, "rw")
        assert refused.value.code == 2
        capsys.readouterr()
    assert server.calls == []


def test_the_help_says_what_each_decision_records(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as shown:
        cli.main(["definitions", "allow", "--help"], prog="loom")
    assert shown.value.code == 0
    text = " ".join(capsys.readouterr().out.split())
    for sentence in (
        "usage: loom definitions allow",
        "it prints both texts with their hashes and the command that records the decision",
        "`--keys KEY KEY` names the two definitions when more than two hold the name.",
        "`--sha256` is the hash of the one `disputes` lists first and `--peer-sha256` of the "
        "other, whatever order `--keys` names them in.",
        "`disputes` needs the viewer role.",
        "`allow` and `confirm` need a token that itself holds the admin role on the namespace, "
        "and a person's token where the namespace requires independent review.",
        "`withdraw` needs the admin role on the namespace.",
        "An allow or a confirm changes no definition.",
        "A record is `current` until either definition is edited and counts for nothing after.",
    ):
        assert sentence in text, sentence
