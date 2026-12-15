"""`loom copy-rule` (the Python SDK's command). `run`: a preview by default, a run with
`--apply`, sent with the revision only when one is named, and what the command prints
and exits with for a service account's recorded run. `save` and `delete`: a dry run
that reads the stored rule until `--apply`. `pause`, `resume` and `schedule`: the
stored rule sent back with one change. `list` and `runs`: the rules with what each
selects, and the namespace's past previews and runs from its audit log."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_output
from loom.cli_apply import APPLY_HINT
from loom.cli_copy_rule import RUNS_OFF

from server.memory.domain.copy_rules import CopyRuleConditions, canonical
from server.operations.arguments import IDENTITY_KEYS
from server.operations.registry import OPERATIONS_BY_NAME
from tests.unit.cli_commands import parsed
from tests.unit.test_cli_curator import _wired

ANSWER: dict[str, Any] = {
    "rule_id": "runbooks",
    "revision": 3,
    "from_namespace": "alice-notes",
    "conditions_sha256": "ab" * 32,
    "matched": 3,
    "would_apply": 1,
    "noop": 1,
    "refused": 1,
    "already_copied": 0,
    "truncated": False,
    "reasons": {"pending": 1, "removed": 1},
    "rows": [
        {"memory_key": "runbook/deploy", "status": "would_apply", "reason": ""},
        {"memory_key": "runbook/pager", "status": "noop", "reason": "pending"},
        {"memory_key": "runbook/old\nline", "status": "refused", "reason": "removed"},
    ],
    "dry_run": True,
    "applied": 0,
    "failed": 0,
    "pending": 1,
}


class _Wire:
    """A server that answers every `memory.copy_rule.run` with one reply and keeps the
    bodies it was sent."""

    def __init__(self, reply: Any) -> None:
        self.reply = reply
        self.bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/v1/memory.copy_rule.run"
        self.bodies.append(json.loads(request.content))
        return httpx.Response(200, json=self.reply)


def _run(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    argv = ["copy-rule", "run", "runbooks", "--namespace", "team", "--org", "acme", *args]
    code = cli.main(argv)
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_apply_without_revision_is_sent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The server decides who runs without a revision: the command sends the run and
    leaves `revision` out of the body, never as a null the server would read as sent."""
    wire = _wired(monkeypatch, tmp_path, _Wire({**ANSWER, "dry_run": False}))
    code, _, err = _run(capsys, "--apply")
    assert (code, err) == (0, "")
    [body] = wire.bodies
    assert (body["rule_id"], body["dry_run"], "revision" in body) == ("runbooks", False, False)
    # With the revision the same command sends it.
    code, _, err = _run(capsys, "--apply", "--revision", "3")
    assert (code, err) == (0, "")
    body = wire.bodies[-1]
    assert (body["rule_id"], body["dry_run"], body["revision"]) == ("runbooks", False, 3)
    assert (body["org"], body["namespace"]) == ("acme", "team")


def test_the_servers_refusal_of_a_run_is_printed_as_worded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    message = "a run names the revision it previewed: preview the rule and send its `revision`"

    def refuses(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            422, json={"detail": {"code": "VALIDATION_FAILED", "message": message}}
        )

    _wired(monkeypatch, tmp_path, refuses)
    code, out, err = _run(capsys, "--apply")
    assert (code, out) == (1, "")
    assert message in err


# What a service account that does not read the source is answered for a run it asked for.
WITHHELD: dict[str, Any] = {
    **ANSWER,
    **dict.fromkeys(
        ("matched", "would_apply", "noop", "refused", "already_copied", "truncated", "reasons")
    ),
    "source_counts": "withheld",
    "rows": [{"memory_key": "runbook/deploy", "status": "applied", "reason": ""}],
    "dry_run": False,
    "applied": 1,
    "outcome": "ran",
    "reason": None,
}


def test_cli_prints_withheld_not_zero(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A count the server withheld is not printed, least of all as 0: a scheduler's log
    that read "0 matched" would say the rule selects nothing."""
    _wired(monkeypatch, tmp_path, _Wire(WITHHELD))
    code, out, err = _run(capsys, "--apply")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "copy rule runbooks revision 3, from alice-notes: run, source counts withheld",
        "applied 1, failed 0; 1 undecided before this call",
        "outcome: ran",
        "  applied: runbook/deploy",
        "",
    ]
    for word in ("matched", "would_apply", "noop", "refused", "already_copied", "None"):
        assert word not in out


def test_a_refused_outcome_exits_1_with_the_answer(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A run recorded `refused` or `failed` answers 200: the command still fails, with
    the answer on stderr, so a scheduled job that proposed nothing does not pass."""
    recorded = {
        **ANSWER,
        "matched": 0,
        "would_apply": 0,
        "noop": 0,
        "refused": 0,
        "reasons": {},
        "rows": [],
        "dry_run": False,
        "pending": 0,
        "source_counts": "served",
    }
    wire = _wired(monkeypatch, tmp_path, _Wire(recorded))
    for outcome, reason in (("refused", "owner_lost_access"), ("failed", "standing_unverified")):
        wire.reply = {**recorded, "outcome": outcome, "reason": reason}
        code, out, err = _run(capsys, "--apply")
        assert (code, out) == (1, "")
        assert "copy rule runbooks revision 3, from alice-notes: run, 0 matched" in err
        assert f"outcome: {outcome} ({reason})" in err
    # A withheld reason prints the outcome alone; `waiting` and `ran` exit 0.
    wire.reply = {**WITHHELD, "applied": 0, "rows": [], "outcome": "refused"}
    code, _, err = _run(capsys, "--apply")
    assert code == 1 and err.rstrip().endswith("outcome: refused")
    wire.reply = {**recorded, "outcome": "waiting", "reason": "deferred", "pending": 25}
    code, out, err = _run(capsys, "--apply")
    assert (code, err) == (0, "")
    assert "outcome: waiting (deferred)" in out


def test_the_default_is_a_preview_that_prints_the_counts_and_the_revision(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    code, out, err = _run(capsys)
    assert (code, err) == (0, "")
    [body] = wire.bodies
    assert body["dry_run"] is True and "revision" not in body
    assert out.split("\n") == [
        "copy rule runbooks revision 3, from alice-notes: preview, 3 matched",
        "would_apply 1, applied 0, failed 0, noop 1, refused 1, already_copied 0; "
        "1 undecided before this call",
        "reasons: pending 1, removed 1",
        "  would_apply: runbook/deploy",
        "  noop (pending): runbook/pager",
        # A key is its writer's text: a line break in it stays on the row's line.
        "  refused (removed): runbook/old\\nline",
        "dry run: nothing was sent; re-run with --apply to send it, with --revision 3",
        "",
    ]


RULE: dict[str, Any] = {
    "rule_id": "runbooks",
    "from_namespace": "alice-notes",
    "conditions": {"tags_all": ["runbook"], "key_prefix": "runbook/"},
    "enabled": True,
    "revision": 3,
    "owner": "alice",
    "schedule": None,
    "executed_as": "copy_rule:runbooks@3",
}
SCHEDULE = {"every_hours": 24, "revision": 3, "consented_at": "2030-01-02T03:04:05", "live": True}
# What `RULE` selects, as its second line of a listing: the conditions with sorted keys.
_SELECTS = '  selects: {"key_prefix": "runbook/", "tags_all": ["runbook"]}'


class _Rules:
    """A server that lists `rules` (the one a read names, as the op does) and answers
    every save with `saved`, keeping each op and body it was sent. A test sets the
    rest, each unset at first: `runs_enabled`, the list answer's
    `unattended_runs_enabled`; `answers`, the answer of any other op; `extra`, keys
    every answer also holds; `refusals`, the status and body an op is refused with."""

    def __init__(self, rules: list[dict[str, Any]], saved: Any = None, status: int = 200) -> None:
        self.rules, self.saved, self.status = rules, saved, status
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.runs_enabled: bool | None = None
        self.answers: dict[str, Any] = {}
        self.extra: dict[str, Any] = {}
        self.refusals: dict[str, tuple[int, Any]] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        self.sent.append((op, body))
        if op in self.refusals:
            status, refusal = self.refusals[op]
            return httpx.Response(status, json=refusal)
        if op == "memory.copy_rule.list":
            named = body.get("rule_id")
            answer: Any = {"rules": [r for r in self.rules if named in (None, r["rule_id"])]}
            if self.runs_enabled is not None:
                answer["unattended_runs_enabled"] = self.runs_enabled
        elif op in self.answers:
            answer = self.answers[op]
        else:
            assert op == "memory.copy_rule.set"
            if self.status != 200:
                return httpx.Response(self.status, json=self.saved)
            answer = self.saved
        return httpx.Response(200, json={**answer, **self.extra})

    @property
    def ops(self) -> list[str]:
        return [op for op, _ in self.sent]

    def now(self, rules: list[dict[str, Any]], saved: Any = None, status: int = 200) -> None:
        """Serve other rules and another answer to a save, with nothing sent yet."""
        self.rules, self.saved, self.status = rules, saved, status
        self.sent.clear()


def _copy_rule(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["copy-rule", *args, "--namespace", "team", "--org", "acme"])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_schedule_reads_the_rule_and_saves_it_with_the_schedule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    saved = {"rule": {**RULE, "schedule": SCHEDULE}, "revised": False}
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], saved))
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--every", "1d", "--revision", "3")
    assert (code, err) == (0, "")
    assert out == "copy rule runbooks revision 3: every 24h, consented 2030-01-02T03:04:05, live\n"
    (read_op, read), (save_op, sent) = wire.sent
    assert (read_op, read["rule_id"]) == ("memory.copy_rule.list", "runbooks")
    assert save_op == "memory.copy_rule.set"
    # The stored rule goes back whole, so the save changes the schedule alone.
    assert {k: sent[k] for k in sent if k not in read} == {
        "from_namespace": "alice-notes",
        "conditions": RULE["conditions"],
        "enabled": True,
        "schedule_hours": 24,
        "schedule_revision": 3,
    }
    assert (sent["org"], sent["namespace"], sent["rule_id"]) == ("acme", "team", "runbooks")

    # A paused rule keeps `enabled: false` in the body and reads as not live.
    paused = {**RULE, "enabled": False}
    wire.now([paused], {"rule": {**paused, "schedule": {**SCHEDULE, "live": False}}})
    code, out, _ = _copy_rule(capsys, "schedule", "runbooks", "--every", "24h", "--revision", "3")
    assert code == 0 and out.endswith(", not live: the rule is paused\n")
    assert wire.sent[1][1]["enabled"] is False

    # A rule the namespace does not hold sends no save.
    wire.now([])
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--every", "1d", "--revision", "3")
    assert (code, out) == (1, "") and "no copy rule runbooks in team" in err
    assert [op for op, _ in wire.sent] == ["memory.copy_rule.list"]

    # A refusal is printed as the server words it.
    words = "the rule is at revision 3: preview that revision and consent to it"
    refusal = {"detail": {"code": "PRECONDITION_FAILED", "message": words}}
    wire.now([RULE], refusal, status=409)
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--every", "1d", "--revision", "2")
    assert (code, out) == (1, "") and words in err


def test_off_sends_zero(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--off")
    assert (code, err, out) == (0, "", "copy rule runbooks revision 3: no schedule\n")
    sent = wire.sent[1][1]
    assert sent["schedule_hours"] == 0 and "schedule_revision" not in sent
    assert (sent["conditions"], sent["enabled"]) == (RULE["conditions"], True)
    # `--off` beside an interval or a revision sends nothing.
    for extra in (["--every", "1d"], ["--revision", "3"]):
        wire.sent.clear()
        code, _, err = _copy_rule(capsys, "schedule", "runbooks", "--off", *extra)
        assert code == 1 and "--off takes neither" in err and wire.sent == []


def test_every_without_a_revision_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--every", "1d")
    assert (code, out) == (1, "")
    assert "--every needs --revision: preview the rule first" in err
    code, out, err = _copy_rule(capsys, "schedule", "runbooks")
    assert (code, out) == (1, "") and "--every" in err and "--off" in err
    assert wire.sent == []


def test_every_takes_hours_or_days_up_to_30_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from loom.cli_copy_rule import every_hours

    assert [every_hours(t) for t in ("1h", "720h", "1d", "30d", "7d")] == [1, 720, 24, 720, 168]
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    for bad in ("0h", "721h", "31d", "0d", "24", "1.5h", "1w", "h", "-1h", " 1h", "1H", ""):
        with pytest.raises(ValueError, match="1h to 720h or 1d to 30d"):
            every_hours(bad)
        code, _, err = _copy_rule(
            capsys, "schedule", "runbooks", f"--every={bad}", "--revision", "3"
        )
        assert code == 1 and "1h to 720h or 1d to 30d" in err, bad
    assert wire.sent == []


def test_list_prints_the_schedule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rules = [
        {**RULE, "rule_id": "a-paused", "enabled": False, "schedule": {**SCHEDULE, "live": False}},
        {**RULE, "owner": "ali\nce"},
        {**RULE, "rule_id": "scheduled", "schedule": SCHEDULE},
    ]
    wire = _wired(monkeypatch, tmp_path, _Rules(rules))
    code, out, err = _copy_rule(capsys, "list")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "a-paused revision 3, from alice-notes, paused, owner alice; "
        "schedule: every 24h for revision 3, consented 2030-01-02T03:04:05, not live; never run",
        _SELECTS,
        # A rule's text stays on its line.
        "runbooks revision 3, from alice-notes, enabled, owner ali\\nce; schedule: none; never run",
        _SELECTS,
        "scheduled revision 3, from alice-notes, enabled, owner alice; "
        "schedule: every 24h for revision 3, consented 2030-01-02T03:04:05, live; never run",
        _SELECTS,
        "",
    ]
    [(op, sent)] = wire.sent
    assert (op, sent["namespace"]) == ("memory.copy_rule.list", "team") and "rule_id" not in sent
    code, out, _ = _copy_rule(capsys, "list", "--json")
    assert code == 0 and json.loads(out) == {"rules": rules}
    # A namespace with no rule prints nothing.
    wire.now([])
    assert _copy_rule(capsys, "list") == (0, "", "")


LAST_RUN: dict[str, Any] = {
    "revision": 3,
    "trigger": "schedule",
    "started_at": "2030-01-03T03:04:05",
    "finished_at": "2030-01-03T03:04:09",
    "outcome": "ran",
    "reason": "",
    "applied": 2,
    "failed": 1,
    "pending": 5,
}
_HEAD = "revision 3, from alice-notes, enabled, owner alice; "
_LIVE = "schedule: every 24h for revision 3, consented 2030-01-02T03:04:05, live; "


def test_list_prints_the_last_run_and_the_next_due(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    refused = {**LAST_RUN, "outcome": "refused", "reason": "restricted", "applied": 0, "failed": 0}
    rules = [
        {**RULE, "rule_id": "a-ran", "schedule": SCHEDULE, "last_run": LAST_RUN}
        | {"next_due": "2030-01-04T03:04:05"},
        # A scheduled rule that never ran is due at its consent.
        {**RULE, "rule_id": "b-never", "schedule": SCHEDULE, "last_run": None}
        | {"next_due": "2030-01-02T03:04:05"},
        # No live schedule: the last run is printed and no due time.
        {**RULE, "rule_id": "c-refused", "last_run": refused, "next_due": None},
        {**RULE, "rule_id": "d-never", "last_run": None, "next_due": None},
    ]
    _wired(monkeypatch, tmp_path, _Rules(rules))
    code, out, err = _copy_rule(capsys, "list")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"a-ran {_HEAD}{_LIVE}"
        "last run 2030-01-03T03:04:05 ran: proposed 2, failed 1, 5 undecided; "
        "next due 2030-01-04T03:04:05",
        _SELECTS,
        f"b-never {_HEAD}{_LIVE}never run; next due 2030-01-02T03:04:05",
        _SELECTS,
        f"c-refused {_HEAD}schedule: none; "
        "last run 2030-01-03T03:04:05 refused (restricted): proposed 0, failed 0, 5 undecided",
        _SELECTS,
        f"d-never {_HEAD}schedule: none; never run",
        _SELECTS,
        "",
    ]
    code, out, _ = _copy_rule(capsys, "list", "--json")
    assert code == 0 and json.loads(out) == {"rules": rules}


def test_list_prints_no_reason_the_server_withheld(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    withheld = {**LAST_RUN, "outcome": "refused", "reason": None, "applied": 0, "failed": 0}
    # A code is the server's text: it stays on its line.
    odd = {**withheld, "reason": "restric\nted"}
    rules = [
        {**RULE, "last_run": withheld, "next_due": None},
        {**RULE, "rule_id": "served", "last_run": odd, "next_due": None},
    ]
    _wired(monkeypatch, tmp_path, _Rules(rules))
    code, out, err = _copy_rule(capsys, "list")
    assert (code, err) == (0, "")
    counts = ": proposed 0, failed 0, 5 undecided"
    assert out.split("\n") == [
        f"runbooks {_HEAD}schedule: none; last run 2030-01-03T03:04:05 refused{counts}",
        _SELECTS,
        f"served {_HEAD}schedule: none; "
        f"last run 2030-01-03T03:04:05 refused (restric\\nted){counts}",
        _SELECTS,
        "",
    ]


def test_schedule_against_a_server_that_ignores_the_fields_fails_and_says_so(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    older = {k: v for k, v in RULE.items() if k not in ("schedule", "executed_as")}
    ignored = ["schedule_hours", "schedule_revision"]
    saved = {"rule": older, "revised": False, "ignored_args": ignored}
    wire = _wired(monkeypatch, tmp_path, _Rules([older], saved))
    code, out, err = _copy_rule(capsys, "schedule", "runbooks", "--every", "1d", "--revision", "3")
    assert (code, out) == (1, "")
    assert "this server does not store copy rule schedules: nothing was scheduled" in err
    # The body was the stored rule, so nothing else changed.
    sent = wire.sent[1][1]
    assert (sent["conditions"], sent["enabled"]) == (older["conditions"], older["enabled"])


# A rule file: the body of a save without the scope the flags name.
FILE: dict[str, Any] = {
    "rule_id": "runbooks",
    "from_namespace": "alice-notes",
    "conditions": {"verified": True, "key_prefix": "runbook/"},
}
_FILE_SELECTS = '  selects: {"key_prefix": "runbook/", "verified": true}'
_UNSET = "  state: paused (the file does not set enabled: a save stores a rule paused)"
_STORED = "would save copy rule runbooks in team: stored at revision 3, owner alice"


def _file(tmp_path: Path, body: object) -> str:
    """The path of a rule file that holds `body`: text as given, anything else as JSON."""
    path = tmp_path / "rule.json"
    path.write_text(body if isinstance(body, str) else json.dumps(body), encoding="utf-8")
    return str(path)


def test_save_without_apply_prints_the_rule_and_sends_no_save(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A save is a dry run until `--apply`: a command that saved by default would pause
    an enabled rule whose file leaves `enabled` out."""
    wire = _wired(monkeypatch, tmp_path, _Rules([]))
    path = _file(tmp_path, FILE)
    code, out, err = _copy_rule(capsys, "save", "--from", path)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "would save copy rule runbooks in team: a new rule",
        "  from: alice-notes",
        _FILE_SELECTS,
        _UNSET,
        APPLY_HINT,
        "",
    ]
    # One read of the rule the file names, and no save.
    [(op, read)] = wire.sent
    assert (op, read["rule_id"], read["namespace"]) == ("memory.copy_rule.list", "runbooks", "team")
    # `--json` prints the body `--apply` would send and asks the server nothing.
    wire.sent.clear()
    code, out, err = _copy_rule(capsys, "save", "--from", path, "--json")
    assert (code, json.loads(out), err) == (0, FILE, APPLY_HINT + "\n")
    assert wire.sent == []
    # `--from -` reads standard input.
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({**FILE, "enabled": True})))
    code, out, _ = _copy_rule(capsys, "save", "--from", "-", "--dry-run")
    assert code == 0 and out.split("\n")[3] == "  state: enabled"
    assert wire.ops == ["memory.copy_rule.list"]


def test_save_without_apply_says_what_changes_for_a_stored_rule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Rules([{**RULE, "schedule": SCHEDULE}]))
    code, out, err = _copy_rule(capsys, "save", "--from", _file(tmp_path, FILE))
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        _STORED,
        "  from: alice-notes",
        _FILE_SELECTS,
        '    stored: {"key_prefix": "runbook/", "tags_all": ["runbook"]}',
        "    a save stores revision 4 and ends the rule's schedule",
        _UNSET,
        "    stored: enabled",
        APPLY_HINT,
        "",
    ]
    assert wire.ops == ["memory.copy_rule.list"]
    # A rule with no schedule has none to end.
    wire.now([RULE])
    _, out, _ = _copy_rule(capsys, "save", "--from", _file(tmp_path, FILE))
    assert out.split("\n")[4] == "    a save stores revision 4"

    # One selection written another way stores no revision: tags in another order, a
    # repeated tag, an empty list and a null are what the server drops before it compares.
    stored = {**RULE, "conditions": {"key_prefix": "runbook/", "tags_all": ["a", "b"]}}
    same = {"tags_all": ["b", "a", "b"], "tags_any": [], "agent": None, "key_prefix": "runbook/"}
    wire.now([stored])
    path = _file(tmp_path, {**FILE, "conditions": same, "enabled": True})
    code, out, _ = _copy_rule(capsys, "save", "--from", path)
    assert code == 0 and out.split("\n") == [
        _STORED,
        "  from: alice-notes",
        '  selects: {"key_prefix": "runbook/", "tags_all": ["a", "b"]}',
        "    the same as revision 3: a save keeps the revision",
        "  state: enabled",
        APPLY_HINT,
        "",
    ]

    # Another source is what the server refuses, and a schedule field is printed as given.
    wire.now([RULE])
    path = _file(tmp_path, {**FILE, "from_namespace": "bob-notes", "schedule_hours": 0})
    code, out, _ = _copy_rule(capsys, "save", "--from", path)
    lines = out.split("\n")
    assert code == 0 and lines[1:3] == [
        "  from: bob-notes",
        "    stored: alice-notes; the server refuses a save that changes a rule's source: "
        "delete the rule and save another",
    ]
    assert lines[-3:] == ["  schedule_hours: 0", APPLY_HINT, ""]


def test_the_dry_run_compares_conditions_as_the_server_stores_them() -> None:
    """The dry run says "the same" by the server's own rule: a comparison that kept an
    empty tag list or a null would announce a revision the save does not store."""
    from loom.cli_copy_rule import _stored_form

    bodies: list[dict[str, Any]] = [
        {"tags_all": ["b", "a", "b"], "key_prefix": "runbook/"},
        {"tags_any": ["z", "y", "z"], "tags_all": []},
        {"memory_type": "fact", "tags_all": [], "tags_any": []},
        {"pinned": True, "verified": None, "agent": None, "updated_within_days": None},
        {"key_prefix": "k/", "served_to": {"readers": 2, "within_days": 30}, "agent": "ci"},
        {"verified": True, "updated_within_days": 7, "tags_all": ["one"], "served_to": None},
    ]
    for body in bodies:
        stored = json.loads(canonical(CopyRuleConditions.model_validate(body)))
        assert _stored_form(body) == stored, body


def test_save_with_apply_posts_the_file_as_the_body(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    written = {**FILE, "conditions": {"tags_all": ["b", "a"], "key_prefix": "runbook/"}}
    path = _file(tmp_path, written)
    conditions = {"key_prefix": "runbook/", "tags_all": ["a", "b"]}
    stored = {**RULE, "revision": 4, "enabled": False, "conditions": conditions}
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": stored, "revised": True}))
    code, out, err = _copy_rule(capsys, "save", "--from", path, "--apply")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "saved: runbooks revision 4, from alice-notes, paused, owner alice; schedule: none",
        '  selects: {"key_prefix": "runbook/", "tags_all": ["a", "b"]}',
        "  a new revision was stored",
        "",
    ]
    # One save and no read. The file's keys go as written (the server sorts the tags),
    # the scope comes from the flags, and a key the file leaves out is not sent.
    [(op, sent)] = wire.sent
    assert op == "memory.copy_rule.set"
    assert {name: sent[name] for name in written} == written
    assert (sent["org"], sent["namespace"]) == ("acme", "team")
    assert not {"enabled", "schedule_hours", "schedule_revision"} & set(sent)

    answer = {"rule": RULE, "revised": False}
    wire.now([RULE], answer)
    code, out, _ = _copy_rule(capsys, "save", "--from", path, "--apply")
    assert code == 0 and out.split("\n")[2:] == ["  the revision is unchanged", ""]
    code, out, err = _copy_rule(capsys, "save", "--from", path, "--apply", "--json")
    assert (code, json.loads(out), err) == (0, answer, "")

    # A refusal is printed as the server words it.
    words = "a saved rule keeps its source namespace: delete the rule and save another"
    wire.now([RULE], {"detail": {"code": "PRECONDITION_FAILED", "message": words}}, status=409)
    code, out, err = _copy_rule(capsys, "save", "--from", path, "--apply")
    assert (code, out) == (1, "")
    assert f"loom copy-rule: [PRECONDITION_FAILED] {words}" in err


def test_a_rule_file_that_is_not_a_rule_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A file the command cannot read as a rule is a usage error, exit 2, with or
    without `--apply`: a key passed through would reach the server as a field the
    person did not mean, and `revision` would read as a guard the op does not have."""
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    keys = (
        "a rule file holds rule_id, from_namespace and conditions, "
        "and may hold enabled, schedule_hours and schedule_revision"
    )
    types = "{path}: rule_id and from_namespace are text and conditions is an object"
    cases: list[tuple[object, str]] = [
        ("{not json", "{path} does not hold JSON"),
        ([FILE], "{path} holds JSON that is not an object"),
        ({k: v for k, v in FILE.items() if k != "conditions"}, "{path} lacks conditions: " + keys),
        ({"rule_id": "runbooks"}, "{path} lacks from_namespace and conditions: " + keys),
        (
            {**FILE, "owner": "alice"},
            "{path} holds 'owner', which a save does not take; a field this SDK does not "
            "know is sent with loom call memory.copy_rule.set --data @FILE "
            "--namespace team --org acme",
        ),
        (
            {**FILE, "namespace": "other"},
            "{path} holds 'namespace': the org and the namespace come from --org and --namespace",
        ),
        ({**FILE, "rule_id": ""}, types),
        ({**FILE, "from_namespace": 7}, types),
        ({**FILE, "conditions": "verified"}, types),
    ]
    for body, text in cases:
        path = _file(tmp_path, body)
        for mode in ([], ["--apply"], ["--json"]):
            code, out, err = _copy_rule(capsys, "save", "--from", path, *mode)
            assert (code, out) == (2, ""), (body, mode)
            assert err == f"loom copy-rule save: {text.format(path=path)}\n"
    missing = str(tmp_path / "none.json")
    code, out, err = _copy_rule(capsys, "save", "--from", missing, "--apply")
    assert (code, out) == (2, "")
    assert err == f"loom copy-rule save: cannot read {missing}: No such file or directory\n"
    # Bytes that are not UTF-8 are not JSON, and standard input is named in words.
    (tmp_path / "rule.json").write_bytes(b'{"rule_id": "\xff"}')
    code, _, err = _copy_rule(capsys, "save", "--from", str(tmp_path / "rule.json"))
    assert code == 2 and err.endswith("rule.json does not hold JSON\n")
    monkeypatch.setattr("sys.stdin", io.StringIO("[]"))
    code, _, err = _copy_rule(capsys, "save", "--from", "-")
    assert code == 2
    assert err == "loom copy-rule save: standard input holds JSON that is not an object\n"
    assert wire.sent == []


def test_the_call_a_refused_rule_file_names_carries_the_namespace_and_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom call memory.copy_rule.set` a refused rule file names leaves
    out the `--namespace` of the save or the `--org`, `--server` and `--profile` it was
    given: copied, it writes the rule to the token's first namespace, in the default org,
    on the default server. Fails too when a run given no session option prints one."""
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    path = _file(tmp_path, {**FILE, "owner": "alice"})
    given = ("--server", "https://loom.example", "--profile", "work")
    code, _, err = _copy_rule(capsys, "save", "--from", path, *given)
    line = err.strip().partition("sent with ")[2]
    assert code == 2 and line == (
        "loom call memory.copy_rule.set --data @FILE --namespace team --org acme "
        "--server https://loom.example --profile work"
    )
    # `@FILE` stands for a file the reader names.
    call = parsed(line.replace("@FILE", f"@{path}"))
    assert (call.target, call.namespace) == ("memory.copy_rule.set", "team")
    assert (call.org, call.server, call.profile) == ("acme", "https://loom.example", "work")
    assert call.body == {**FILE, "owner": "alice"}
    # A run given no session option.
    assert cli.main(["copy-rule", "save", "--from", path, "--namespace", "team"]) == 2
    assert capsys.readouterr().err.endswith(
        " is sent with loom call memory.copy_rule.set --data @FILE --namespace team\n"
    )
    assert wire.sent == []


def test_a_rule_file_that_holds_the_org_or_the_namespace_is_given_no_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a rule file that holds `org` or `namespace` after a key a save does not
    take is pointed to `loom call memory.copy_rule.set`: run with that file, the call
    writes where the file says, not to the `--namespace` and `--org` the line names."""
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    comes = "the org and the namespace come from --org and --namespace"
    for more, held in (
        ({"owner": "alice", "namespace": "other", "org": "elsewhere"}, "'org' and 'namespace'"),
        ({"owner": "alice", "namespace": "other"}, "'namespace'"),
        ({"revision": 3, "org": "elsewhere"}, "'org'"),
    ):
        path = _file(tmp_path, {**FILE, **more})
        given = ("--server", "https://loom.example")
        code, out, err = _copy_rule(capsys, "save", "--from", path, *given)
        assert (code, out) == (2, ""), more
        assert err == f"loom copy-rule save: {path} holds {held}: {comes}\n"
    assert wire.sent == []


_EVERY = "schedule: every 24h for revision 3, consented 2030-01-02T03:04:05, "


def test_pause_and_resume_send_the_stored_rule_with_the_state_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scheduled = {**RULE, "schedule": SCHEDULE}
    paused = {**RULE, "enabled": False, "schedule": {**SCHEDULE, "live": False}}
    wire = _wired(monkeypatch, tmp_path, _Rules([scheduled], {"rule": paused, "revised": False}))
    code, out, err = _copy_rule(capsys, "pause", "runbooks")
    assert (code, err) == (0, "")
    # A paused rule keeps its schedule, which reads as not live.
    was = "paused: runbooks revision 3, from alice-notes, paused, owner alice; "
    assert out == f"{was}{_EVERY}not live\n"
    (read_op, read), (save_op, sent) = wire.sent
    assert (read_op, read["rule_id"]) == ("memory.copy_rule.list", "runbooks")
    assert save_op == "memory.copy_rule.set"
    # The stored source and conditions go back with the state and no schedule field: a
    # save that leaves the schedule out keeps it.
    assert {k: sent[k] for k in sent if k not in read} == {
        "from_namespace": "alice-notes",
        "conditions": RULE["conditions"],
        "enabled": False,
    }
    assert (sent["org"], sent["namespace"], sent["rule_id"]) == ("acme", "team", "runbooks")

    answer = {"rule": scheduled, "revised": False}
    wire.now([paused], answer)
    code, out, err = _copy_rule(capsys, "resume", "runbooks")
    assert (code, err) == (0, "")
    assert out == f"resumed: runbooks {_HEAD}{_EVERY}live\n"
    sent = wire.sent[1][1]
    assert sent["enabled"] is True and sent["conditions"] == RULE["conditions"]
    assert not {"schedule_hours", "schedule_revision"} & set(sent)
    code, out, err = _copy_rule(capsys, "resume", "runbooks", "--json")
    assert (code, json.loads(out), err) == (0, answer, "")

    # A rule the namespace does not hold sends no save.
    wire.now([])
    for action in ("pause", "resume"):
        wire.sent.clear()
        code, out, err = _copy_rule(capsys, action, "runbooks")
        assert (code, out) == (1, "") and "no copy rule runbooks in team" in err
        assert wire.ops == ["memory.copy_rule.list"]

    # A refusal is printed as the server words it.
    words = "another person owns this copy rule"
    wire.now([scheduled], {"detail": {"code": "AUTH_INSUFFICIENT", "message": words}}, status=403)
    code, out, err = _copy_rule(capsys, "pause", "runbooks")
    assert (code, out) == (1, "") and words in err

    # A rule this server cannot read goes back as stored, and the server decides: a
    # replica that cannot read the conditions refuses the save and stores nothing,
    # where a command that refused first would also stop one that can read them.
    unread = {**scheduled, "conditions": {"verified": True, "newer": 1}, "readable": False}
    errors = [{"loc": ["body", "conditions", "newer"], "msg": "Extra inputs are not permitted"}]
    refusal = {"code": "VALIDATION_FAILED", "message": "request validation failed"}
    wire.now([unread], {"detail": {**refusal, "errors": errors}}, status=422)
    code, out, err = _copy_rule(capsys, "pause", "runbooks")
    assert (code, out) == (1, "")
    assert "body.conditions.newer: Extra inputs are not permitted" in err
    assert wire.ops == ["memory.copy_rule.list", "memory.copy_rule.set"]
    assert wire.sent[1][1]["conditions"] == unread["conditions"]

    # The op has no compare-and-swap: a save that stored a revision met a rule that
    # changed after the read, and the command fails after it says what was stored.
    anew = {**paused, "revision": 4, "schedule": None}
    wire.now([scheduled], {"rule": anew, "revised": True})
    code, out, err = _copy_rule(capsys, "pause", "runbooks")
    assert code == 1
    assert out == f"{was.replace('revision 3', 'revision 4')}schedule: none\n"
    assert err == (
        "loom copy-rule pause: the rule changed or was deleted between the read and the "
        "save, and this save stored the conditions it read as revision 4, with no schedule; "
        "list the rule, and save or delete it if that is not what you meant\n"
    )


def test_delete_is_a_dry_run_until_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE]))
    wire.answers["memory.copy_rule.delete"] = {"rule_id": "runbooks", "deleted": True}
    code, out, err = _copy_rule(capsys, "delete", "runbooks")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"would delete: runbooks {_HEAD}schedule: none",
        _SELECTS,
        "No memory is deleted: the copies the rule proposed stay.",
        APPLY_HINT,
        "",
    ]
    [(op, read)] = wire.sent
    assert (op, read["rule_id"]) == ("memory.copy_rule.list", "runbooks")
    wire.sent.clear()
    code, out, err = _copy_rule(capsys, "delete", "runbooks", "--json")
    assert (code, json.loads(out), err) == (0, {"rule_id": "runbooks"}, APPLY_HINT + "\n")
    assert wire.sent == []
    # A rule the namespace does not hold.
    wire.now([])
    code, out, err = _copy_rule(capsys, "delete", "runbooks")
    assert (code, out) == (1, "") and "no copy rule runbooks in team" in err
    assert wire.ops == ["memory.copy_rule.list"]

    # `--apply` sends the delete and reads nothing first: the op is idempotent.
    wire.now([RULE])
    code, out, err = _copy_rule(capsys, "delete", "runbooks", "--apply")
    assert (code, out, err) == (0, "deleted copy rule runbooks; no memory was deleted\n", "")
    [(op, sent)] = wire.sent
    assert op == "memory.copy_rule.delete"
    assert (sent["rule_id"], sent["org"], sent["namespace"]) == ("runbooks", "acme", "team")
    gone = {"rule_id": "runbooks", "deleted": False}
    wire.answers["memory.copy_rule.delete"] = gone
    code, out, err = _copy_rule(capsys, "delete", "runbooks", "--apply")
    assert (code, out, err) == (0, "copy rule runbooks was already deleted\n", "")
    code, out, err = _copy_rule(capsys, "delete", "runbooks", "--apply", "--json")
    assert (code, json.loads(out), err) == (0, gone, "")
    refusals = (
        (404, "RESOURCE_NOT_FOUND", "no copy rule 'runbooks' in this namespace"),
        (403, "AUTH_INSUFFICIENT", "the rule's owner or a namespace administrator deletes it"),
    )
    for status, name, words in refusals:
        refusal = {"detail": {"code": name, "message": words}}
        wire.refusals["memory.copy_rule.delete"] = (status, refusal)
        code, out, err = _copy_rule(capsys, "delete", "runbooks", "--apply")
        assert (code, out) == (1, "") and f"loom copy-rule: [{name}] {words}" in err


def test_run_sends_the_limit_and_prints_json(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = _wired(monkeypatch, tmp_path, _Wire(ANSWER))
    hint = f"{APPLY_HINT}, with --revision 3"
    code, _, err = _run(capsys, "--limit", "500")
    assert (code, err) == (0, "") and wire.bodies[-1]["limit"] == 500
    # Without the flag the server's own default lists the rows.
    _run(capsys)
    assert "limit" not in wire.bodies[-1]

    # `--json` prints the answer alone, so a row's ids and hashes can be read; the
    # preview's hint goes to standard error.
    code, out, err = _run(capsys, "--json")
    assert (code, json.loads(out), err) == (0, ANSWER, hint + "\n")
    # A run recorded `refused` or `failed` prints its answer and still fails.
    wire.reply = {**ANSWER, "dry_run": False, "outcome": "refused", "reason": "owner_lost_access"}
    code, out, err = _run(capsys, "--apply", "--json")
    assert code == 1 and json.loads(out) == wire.reply
    assert err == "loom copy-rule: the run was recorded refused (owner_lost_access)\n"
    wire.reply = {**WITHHELD, "outcome": "failed"}
    code, out, err = _run(capsys, "--apply", "--json")
    assert code == 1 and json.loads(out) == wire.reply
    assert err == "loom copy-rule: the run was recorded failed\n"
    wire.reply = WITHHELD
    code, out, err = _run(capsys, "--apply", "--json")
    assert (code, json.loads(out), err) == (0, WITHHELD, "")

    # Fewer rows than the counts cover: the text says how many were listed.
    wire.reply = {**ANSWER, "would_apply": 5}
    code, out, _ = _run(capsys)
    assert code == 0 and out.split("\n")[-4:] == [
        "  refused (removed): runbook/old\\nline",
        "  listed 3 of 7; --limit lists up to 1000",
        hint,
        "",
    ]
    # Withheld counts are no count: the line is not printed from them.
    wire.reply = {**WITHHELD, "applied": 4}
    code, out, _ = _run(capsys, "--apply")
    assert code == 0 and "listed" not in out


NOW = datetime(2030, 1, 3, 3, 4, 5, 678901, tzinfo=UTC)
# 90 days before `NOW`, to the second.
SINCE = "2029-10-05T03:04:05+00:00"
# The subject of the audit row a preview leaves.
SUBJECT: dict[str, Any] = {
    "rule_id": "runbooks",
    "revision": 3,
    "conditions_sha256": "ab" * 32,
    "from_namespace": "alice-notes",
    "dry_run": True,
    "matched": 4,
    "would_apply": 3,
    "noop": 1,
    "refused": 0,
    "already_copied": 0,
    "truncated": False,
    "reasons": {"pending": 1},
    "applied": 0,
    "failed": 0,
    "pending": 1,
}
_MORE = "More: repeat the command with cursor=older for the next, older page."


def _record(ts: str, actor: str, subject: object) -> dict[str, Any]:
    """An audit row as `audit.list` serves it with the fields the command asks for."""
    text = subject if isinstance(subject, str) else json.dumps(subject)
    return {"ts": ts, "actor": actor, "subject": text, "request_id": f"req-{ts}"}


def _past(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, rows: list[dict[str, Any]], cursor: Any = None
) -> _Rules:
    """A server whose audit log holds `rows`, read at `NOW`."""
    monkeypatch.setattr("loom.cli_copy_rule._now", lambda: NOW)
    wire = _wired(monkeypatch, tmp_path, _Rules([]))
    wire.answers["audit.list"] = {"rows": rows, "next_cursor": cursor}
    return wire


def test_runs_reads_the_audit_log_as_the_dashboard_does(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ran = {**SUBJECT, "dry_run": False, "would_apply": 0, "applied": 2, "authorized_by": "alice"}
    kept = {name: ran[name] for name in ("rule_id", "revision", "dry_run", "failed")}
    hidden = {"source_counts": "withheld"}
    withheld = {**kept, **hidden, "applied": 1, "authorized_by": "alice"}
    rows = [
        _record("2030-01-03T03:04:05.000", "loom", {**ran, "trigger": "schedule"}),
        _record("2030-01-03T02:00:00.000", "ci-bot", {**withheld, "trigger": "request"}),
        _record("2030-01-03T01:00:00.000", "ci-bot", {**ran, "trigger": "request"}),
        _record("2030-01-02T10:00:00.000", "alice", {**ran, "trigger": "manual"}),
        _record("2030-01-02T09:00:00.000", "bob", SUBJECT),
        # A preview names no owner: the caller made it.
        _record("2030-01-02T08:00:00.000", "carol", {**kept, "dry_run": True} | hidden),
        # A count the record lacks is not a zero, and a rule id stays on its line.
        _record(
            "2030-01-02T07:00:00.000",
            "bob",
            {k: v for k, v in SUBJECT.items() if k != "noop"} | {"rule_id": "run\x1bbooks"},
        ),
        _record("2030-01-02T06:00:00.000", "dave", "not json"),
        _record("2030-01-02T05:00:00.000", "dave", {"rule_id": "runbooks", "revision": "3"}),
    ]
    wire = _past(monkeypatch, tmp_path, rows, cursor="older")
    code, out, err = _copy_rule(capsys, "runs")
    assert (code, err) == (0, "")
    counts = "applied 2, failed 0, noop 1, refused 0"
    assert out.split("\n") == [
        f"2030-01-03T03:04:05.000  runbooks revision 3  scheduled run: {counts}; by alice",
        "2030-01-03T02:00:00.000  runbooks revision 3  requested run: applied 1, failed 0, "
        "source counts withheld; by alice, requested by ci-bot",
        f"2030-01-03T01:00:00.000  runbooks revision 3  requested run: {counts}; "
        "by alice, requested by ci-bot",
        f"2030-01-02T10:00:00.000  runbooks revision 3  run: {counts}; by alice",
        "2030-01-02T09:00:00.000  runbooks revision 3  preview: "
        "would_apply 3, noop 1, refused 0; by bob",
        "2030-01-02T08:00:00.000  runbooks revision 3  preview: source counts withheld; by carol",
        "2030-01-02T07:00:00.000  run\\x1bbooks revision 3  preview: "
        "would_apply 3, noop -, refused 0; by bob",
        "2030-01-02T06:00:00.000  (a record this command cannot read); by dave",
        "2030-01-02T05:00:00.000  (a record this command cannot read); by dave",
        f"9 records since {SINCE}",
        _MORE,
        "",
    ]
    # One read: the namespace's run records of the last 90 days at the op's own page
    # size, with the four fields the lines print.
    [(op, sent)] = wire.sent
    assert op == "audit.list"
    assert (sent["org"], sent["namespace"]) == ("acme", "team")
    assert sent["event_type"] == "memory.copy_rule.run"
    assert sent["fields"] == ["ts", "actor", "subject", "request_id"]
    assert sent["since"] == SINCE and "limit" not in sent

    # An empty page prints one line.
    wire.answers["audit.list"] = {"rows": [], "next_cursor": None}
    code, out, err = _copy_rule(capsys, "runs")
    assert (code, err) == (0, "")
    assert out == (
        f"No preview or run of a copy rule is recorded in team since {SINCE}. "
        "A namespace this token cannot read lists none.\n"
    )


def test_runs_filters_by_rule_and_takes_the_ops_fields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    other = {**SUBJECT, "rule_id": "notes"}
    rows = [
        _record("2030-01-03T03:00:00.000", "alice", SUBJECT),
        _record("2030-01-03T02:00:00.000", "alice", other),
        _record("2030-01-03T01:00:00.000", "bob", SUBJECT),
        _record("2030-01-03T00:30:00.000", "bob", other),
        _record("2030-01-03T00:00:00.000", "bob", "not json"),
    ]
    wire = _past(monkeypatch, tmp_path, rows, cursor="older")
    preview = "runbooks revision 3  preview: would_apply 3, noop 1, refused 0; by "
    code, out, err = _copy_rule(capsys, "runs", "--rule", "runbooks")
    assert (code, err) == (0, "")
    # The op has no filter on a record's rule: the count says how many records the
    # page held, so a short list is not read as the rule's whole history.
    assert out.split("\n") == [
        f"2030-01-03T03:00:00.000  {preview}alice",
        f"2030-01-03T01:00:00.000  {preview}bob",
        f"2 of 5 records since {SINCE} name rule runbooks",
        _MORE,
        "",
    ]
    code, out, err = _copy_rule(capsys, "runs", "--rule", "runbooks", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"rows": [rows[0], rows[2]], "next_cursor": "older"}
    _copy_rule(capsys, "runs", "--limit", "200")
    assert wire.sent[-1][1]["limit"] == 200

    # The op's other fields are `name=value` tokens, sent as given: before the options
    # (the helper appends `--namespace` and `--org`) and after them.
    tokens = ["cursor=abc", "since=2030-01-01T00:00:00Z", "actor=alice", "actor=human:alice"]
    given = {"cursor": "abc", "since": "2030-01-01T00:00:00Z", "actor": ["alice", "human:alice"]}
    code, out, err = _copy_rule(capsys, "runs", *tokens)
    assert (code, err) == (0, "")
    sent = wire.sent[-1][1]
    assert {name: sent[name] for name in given} == given and "limit" not in sent
    assert out.split("\n")[-3] == "5 records since 2030-01-01T00:00:00Z"
    code = cli.main(["copy-rule", "runs", "--namespace", "team", "--org", "acme", *tokens])
    assert code == 0 and {name: wire.sent[-1][1][name] for name in given} == given
    # `limit=` is a token without `--limit`, and `org=` names the org without `--org`.
    code = cli.main(["copy-rule", "runs", "--namespace", "team", "limit=7", "org=other"])
    sent = wire.sent[-1][1]
    assert (code, sent["limit"], sent["org"], sent["namespace"]) == (0, 7, "other", "team")
    capsys.readouterr()

    # A field a flag sets is not also a token: exit 2 before any request.
    wire.sent.clear()
    twice = (
        (["namespace=other"], "namespace"),
        (["event_type=x"], "event_type"),
        (["fields=ts"], "fields"),
        (["org=other"], "org"),
        (["--limit", "5", "limit=6"], "limit"),
    )
    for extra, field in twice:
        code, out, err = _copy_rule(capsys, "runs", *extra)
        assert (code, out) == (2, ""), extra
        assert err.startswith(f"loom copy-rule runs: {field} is set by a flag and by a field")
    # A name `audit.list` does not take is argparse's exit.
    with pytest.raises(SystemExit) as exit_:
        _copy_rule(capsys, "runs", "curser=x")
    assert exit_.value.code == 2 and wire.sent == []


def test_runs_says_what_a_refusal_means(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A 403 on a command named for copy rules names the audit log: the refusal alone
    does not say that past runs are read from it."""
    wire = _past(monkeypatch, tmp_path, [])
    words = "viewer on team is required"
    refusal = {"detail": {"code": "AUTH_INSUFFICIENT", "message": words}}
    wire.refusals["audit.list"] = (403, refusal)
    code, out, err = _copy_rule(capsys, "runs")
    assert (code, out) == (1, "")
    assert err.split("\n")[:2] == [
        "loom copy-rule runs: past runs are read from the namespace's audit log "
        "(audit.list), which this token may not read",
        f"loom copy-rule: [AUTH_INSUFFICIENT] {words}",
    ]


def test_list_prints_what_each_rule_selects(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rules = [
        RULE,
        # Conditions a later build stored: printed as served, keys sorted, and marked.
        {**RULE, "rule_id": "later", "readable": False}
        | {"conditions": {"verified": True, "newer": {"b": 1, "a": "é"}}},
        {**RULE, "rule_id": "odd", "readable": True, "conditions": {"key_prefix": "run\nbook/"}},
        # A no-break space is not printable, and JSON does not escape it on its own.
        {**RULE, "rule_id": "spaced", "readable": True, "conditions": {"tags_all": ["a\u00a0b"]}},
    ]
    _wired(monkeypatch, tmp_path, _Rules(rules))
    code, out, err = _copy_rule(capsys, "list")
    assert (code, err) == (0, "")
    line = f" {_HEAD}schedule: none; never run"
    assert out.split("\n") == [
        "runbooks" + line,
        _SELECTS,
        "later" + line,
        '  selects: {"newer": {"a": "é", "b": 1}, "verified": true} '
        "(this server cannot read these conditions: the rule selects nothing here)",
        "odd" + line,
        '  selects: {"key_prefix": "run\\nbook/"}',
        "spaced" + line,
        '  selects: {"tags_all": ["a\\u00a0b"]}',
        "",
    ]
    # The line is what a rule file takes: its JSON reads back as the conditions.
    shown = out.split("\n")[-2].removeprefix("  selects: ")
    assert json.loads(shown) == {"tags_all": ["a\u00a0b"]}


def test_list_schedule_and_resume_say_when_unattended_runs_are_off(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A rule's `live` does not account for the deployment's switch: without the line a
    live schedule with a due time reads as a run that will be made."""
    assert RUNS_OFF == (
        "Scheduled and requested runs are turned off on this deployment "
        "(LOOM_COPY_RULE_RUNS_ENABLED). No rule runs unattended; schedules are kept."
    )
    due = "2030-01-02T03:04:05"
    scheduled = {**RULE, "schedule": SCHEDULE, "last_run": None, "next_due": due}
    saved = {"rule": {**RULE, "schedule": SCHEDULE}, "revised": False}
    consent = ["schedule", "runbooks", "--every", "1d", "--revision", "3"]
    wire = _wired(monkeypatch, tmp_path, _Rules([scheduled], saved))
    wire.runs_enabled = False
    code, out, err = _copy_rule(capsys, "list")
    assert (code, err) == (0, "")
    assert out.split("\n") == [RUNS_OFF, f"runbooks {_HEAD}{_LIVE}never run", _SELECTS, ""]
    code, out, _ = _copy_rule(capsys, *consent)
    live = "copy rule runbooks revision 3: every 24h, consented 2030-01-02T03:04:05, live"
    assert code == 0 and out.split("\n") == [live, RUNS_OFF, ""]
    code, out, _ = _copy_rule(capsys, "resume", "runbooks")
    assert code == 0 and out.split("\n") == [f"resumed: runbooks {_HEAD}{_EVERY}live", RUNS_OFF, ""]

    # No schedule, no line: `--off`, a resumed rule without one, and an empty listing.
    wire.now([RULE], {"rule": RULE, "revised": False})
    off = "copy rule runbooks revision 3: no schedule\n"
    assert _copy_rule(capsys, "schedule", "runbooks", "--off") == (0, off, "")
    code, out, _ = _copy_rule(capsys, "resume", "runbooks")
    assert code == 0 and out == f"resumed: runbooks {_HEAD}schedule: none\n"
    wire.now([])
    assert _copy_rule(capsys, "list") == (0, "", "")

    # The switch on, or an answer that leaves the field out: the runs are made.
    for enabled in (True, None):
        wire.runs_enabled = enabled
        wire.now([scheduled], saved)
        for argv in (["list"], consent, ["resume", "runbooks"]):
            code, out, _ = _copy_rule(capsys, *argv)
            assert code == 0 and RUNS_OFF not in out, (enabled, argv)
        assert f"; next due {due}\n" in _copy_rule(capsys, "list")[1]


def test_notes_go_to_standard_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """What the server did not apply and what an answer is missing follow the text on
    standard error, once each; `--json` prints none, since the answer holds them."""
    extra = {"ignored_args": ["limit"], "degraded": ["audit: one part was not read"]}
    lines = cli_output.notes(extra)
    assert len(lines) == 2
    noted = "".join(line + "\n" for line in lines)
    monkeypatch.setattr("loom.cli_copy_rule._now", lambda: NOW)
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    wire.extra = extra
    wire.answers = {
        "memory.copy_rule.run": ANSWER,
        "memory.copy_rule.delete": {"rule_id": "runbooks", "deleted": True},
        "audit.list": {"rows": [_record("2030-01-03T03:00:00.000", "alice", SUBJECT)]},
    }
    path = _file(tmp_path, FILE)
    commands = (
        ["list"],
        ["run", "runbooks"],
        ["runs"],
        ["save", "--from", path, "--apply"],
        # The read and the save hold the same notes: each line is printed once.
        ["pause", "runbooks"],
        ["delete", "runbooks", "--apply"],
    )
    for argv in commands:
        code, out, err = _copy_rule(capsys, *argv)
        assert (code, err) == (0, noted) and out, argv
        code, out, err = _copy_rule(capsys, *argv, "--json")
        assert code == 0 and json.loads(out)["ignored_args"] == ["limit"], argv
        assert err == (f"{APPLY_HINT}, with --revision 3\n" if argv[0] == "run" else ""), argv
    # The read of a dry run, and the read and the save of a schedule.
    for argv in (["save", "--from", path], ["delete", "runbooks"], ["resume", "runbooks"]):
        assert _copy_rule(capsys, *argv)[2] == noted, argv
    assert _copy_rule(capsys, "schedule", "runbooks", "--off")[2] == noted


def test_a_server_without_copy_rules_says_so(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A server that lacks an op's route answers a 404 with no code, which reads as
    `Not Found`: the command says what it means and that nothing was changed."""
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    path = _file(tmp_path, FILE)
    absent = (404, {"detail": "Not Found"})
    for name in ("list", "set", "delete", "run"):
        wire.refusals[f"memory.copy_rule.{name}"] = absent
    behind = (
        "this server does not serve copy rules yet (a server a release behind answered); "
        "nothing was changed. Try again after the upgrade."
    )
    commands = (
        ["list"],
        ["save", "--from", path, "--apply"],
        ["pause", "runbooks"],
        ["delete", "runbooks", "--apply"],
        ["run", "runbooks"],
        ["schedule", "runbooks", "--off"],
    )
    for argv in commands:
        code, out, err = _copy_rule(capsys, *argv)
        assert (code, out) == (1, ""), argv
        assert err.split("\n")[0] == f"loom copy-rule {argv[0]}: {behind}", argv
        assert "Not Found" in err

    # A handler's own 404 names a code and prints as the server words it.
    words = "no copy rule 'runbooks' in this namespace"
    held = (404, {"detail": {"code": "RESOURCE_NOT_FOUND", "message": words}})
    wire.refusals = {"memory.copy_rule.run": held, "memory.copy_rule.delete": held}
    for argv in (["run", "runbooks"], ["delete", "runbooks", "--apply"]):
        code, out, err = _copy_rule(capsys, *argv)
        assert (code, out) == (1, "") and words in err, argv
        assert "does not serve copy rules" not in err
    # `runs` reads the audit log, which a server a release behind serves.
    wire.refusals = {"audit.list": absent}
    code, out, err = _copy_rule(capsys, "runs")
    assert (code, out) == (1, "") and "does not serve copy rules" not in err


def test_the_bodies_sent_are_the_ops_inputs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each body the command builds is one its op takes: a key the op lacks would be
    answered in `ignored_args` and do nothing."""
    monkeypatch.setattr("loom.cli_copy_rule._now", lambda: NOW)
    wire = _wired(monkeypatch, tmp_path, _Rules([RULE], {"rule": RULE, "revised": False}))
    wire.answers = {
        "memory.copy_rule.run": ANSWER,
        "memory.copy_rule.delete": {"rule_id": "runbooks", "deleted": True},
        "audit.list": {"rows": []},
    }
    path = _file(tmp_path, {**FILE, "enabled": True})
    commands = (
        ["save", "--from", path, "--apply"],
        ["pause", "runbooks"],
        ["delete", "runbooks", "--apply"],
        ["run", "runbooks", "--limit", "5"],
        ["runs", "--limit", "5", "actor=alice", "cursor=abc"],
    )
    for argv in commands:
        assert _copy_rule(capsys, *argv)[0] == 0, argv
    assert set(wire.ops) == {
        "memory.copy_rule.set",
        "memory.copy_rule.list",
        "memory.copy_rule.delete",
        "memory.copy_rule.run",
        "audit.list",
    }
    for op, body in wire.sent:
        model = OPERATIONS_BY_NAME[op].input_model
        model.model_validate(body)
        assert set(body) <= set(model.model_fields) | IDENTITY_KEYS, op


def test_the_help_names_every_action(capsys: pytest.CaptureFixture[str]) -> None:
    for action in ("save", "pause", "resume", "delete", "run", "schedule", "list", "runs"):
        with pytest.raises(SystemExit) as exit_:
            cli.main(["copy-rule", action, "--help"])
        assert exit_.value.code == 0
        text = " ".join(capsys.readouterr().out.split())
        for word in ("save", "pause", "resume", "delete", "runs", "--from", "--rule", "--limit"):
            assert word in text, (action, word)
