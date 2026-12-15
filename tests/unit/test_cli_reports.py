"""`loom reports` (the Python SDK's command): `list` prints a namespace's reports or its
reported revisions, `show` prints one report, six actions settle one under the version
they read, `evidence` adds references and `file` files a report.

These tests fail when a flag is sent under another field or with a default nobody gave,
when a token overrides a flag or names another scope, when an action is sent without the
version read in the same run or is sent again after a conflict, when a missing id is
told apart from one the caller may not read, when `show` drops a part of the report or
prints a stored control character, when a refusal exits 0 or hides the server's code and
reason, and when a note of the answer reaches standard output.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_args

import httpx
import pytest
from loom import cli, cli_proposals, cli_reports

from server.cli.login import SDK_COMMANDS
from server.knowledge.api.models_reports import (
    KnowledgeReport,
    KnowledgeReportDetail,
    KnowledgeReportsEvidenceInput,
    KnowledgeReportsEvidenceOutput,
    KnowledgeReportsGetInput,
    KnowledgeReportsGetOutput,
    KnowledgeReportsListInput,
    KnowledgeReportsListOutput,
    KnowledgeReportsSubmitInput,
    KnowledgeReportsSubmitOutput,
    KnowledgeReportsUpdateInput,
    KnowledgeReportsUpdateOutput,
    KnowledgeReportTarget,
    ReportActionWire,
    ReportKindWire,
    ReportStateWire,
    ResolutionKindWire,
    TargetKindWire,
)
from tests.unit.cli_commands import parsed
from tests.unit.clock_fake import ManualClock
from tests.unit.test_cli_curator import _wired

NOW = datetime(2027, 1, 15, 12, tzinfo=UTC).timestamp()
AT = "2027-01-15 09:00:00.000"
EARLIER = "2027-01-13 12:00:00.000"
RID = "rep-0123456789abcdef"
VERSION = 1765000000000000001
BEARER = "private-admin-bearer"
SCOPE = {"org": "acme", "namespace": "team"}
# What the session stamps on every call; a body that names another value keeps it.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
LIST, GET = cli_reports.LIST_OP, cli_reports.GET_OP
UPDATE, EVIDENCE, SUBMIT = cli_reports.UPDATE_OP, cli_reports.EVIDENCE_OP, cli_reports.SUBMIT_OP
# The state each wire action leaves a report in.
MOVES = {
    "take": "taken",
    "release": "open",
    "request_evidence": "needs_evidence",
    "resolve": "resolved",
    "dismiss": "dismissed",
    "reopen": "open",
}
NOT_FOUND = "no report you can read has this id"


def _report(report_id: str = RID, **more: Any) -> dict[str, Any]:
    """A report about a memory row, as `knowledge.reports.get` serves it."""
    fields = {
        "version": 3,
        "kind": "incorrect",
        "state": "open",
        "target_kind": "memory",
        "target_key": "glossary/sla",
        "target_version": VERSION,
        "reporter": "human:ann",
        "created_at": AT,
        "updated_at": AT,
        "problem": "The SLA is four hours, not eight.",
        **more,
    }
    return KnowledgeReportDetail(report_id=report_id, **fields).model_dump(mode="json")


def _target(**more: Any) -> dict[str, Any]:
    fields = {"report_count": 1, "reporter_count": 1, "run_count": 0, "last_reported_at": AT}
    return KnowledgeReportTarget(**{**fields, **more}).model_dump(mode="json")


class _Server:
    """A deployment's five report operations. Each body is read through the operation's
    input model and kept without the session's own identity, and each answer is its
    output model's. `refusals` refuses one operation while the others are served,
    `lacks` names fields this deployment serves a call without and reports as ignored,
    and `extra` lays keys over one operation's answer."""

    def __init__(
        self,
        reports: list[dict[str, Any]] | None = None,
        targets: list[dict[str, Any]] | None = None,
        truncated: bool = False,
    ) -> None:
        self.reports = {r["report_id"]: r for r in reports or []}
        self.targets = targets or []
        self.truncated = truncated
        self.refusals: dict[str, tuple[int, dict[str, Any]]] = {}
        self.lacks: set[str] = set()
        self.extra: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _answer(self, op: str, body: dict[str, Any]) -> Any:
        if op == LIST:
            asked = KnowledgeReportsListInput.model_validate(body)
            if asked.group_by:
                targets = [KnowledgeReportTarget(**t) for t in self.targets]
                return KnowledgeReportsListOutput(targets=targets, truncated=self.truncated)
            rows = [
                KnowledgeReport(**{name: r[name] for name in KnowledgeReport.model_fields})
                for r in self.reports.values()
            ]
            return KnowledgeReportsListOutput(reports=rows, truncated=self.truncated)
        if op == GET:
            held = self.reports.get(KnowledgeReportsGetInput.model_validate(body).report_id)
            return KnowledgeReportsGetOutput(
                found=held is not None, report=KnowledgeReportDetail(**held) if held else None
            )
        if op == UPDATE:
            update = KnowledgeReportsUpdateInput.model_validate(body)
            held = self.reports[update.report_id]
            assert update.action is not None and update.expected_version == held["version"]
            return KnowledgeReportsUpdateOutput(
                report_id=update.report_id, state=MOVES[update.action], version=held["version"] + 1
            )
        if op == EVIDENCE:
            added = KnowledgeReportsEvidenceInput.model_validate(body)
            return KnowledgeReportsEvidenceOutput(
                report_id=added.report_id, state="taken", version=4
            )
        assert op == SUBMIT, op
        KnowledgeReportsSubmitInput.model_validate(body)
        return KnowledgeReportsSubmitOutput(report_id="rep-new", state="open", version=1)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        assert set(SESSION) <= set(body), body
        self.calls.append((op, {k: v for k, v in body.items() if SESSION.get(k) != v}))
        if op in self.refusals:
            status, detail = self.refusals[op]
            return httpx.Response(status, json={"detail": detail})
        ignored = sorted(self.lacks & set(body))
        served = {name: value for name, value in body.items() if name not in ignored}
        answer = self._answer(op, served).model_dump(mode="json")
        notes = {"ignored_args": ignored} if ignored else {}
        return httpx.Response(200, json={**answer, **notes, **self.extra.get(op, {})})


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_proposals.time, "time", ManualClock(NOW).time)


def _run(
    capsys: pytest.CaptureFixture[str], *args: str, tail: tuple[str, ...] = ()
) -> tuple[int, str, str]:
    """Run `loom reports <args> --namespace team --org acme <tail>`."""
    code = cli.main(["reports", *args, "--namespace", "team", "--org", "acme", *tail])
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


def test_the_command_is_in_both_command_lists_and_its_help_names_loom_report() -> None:
    families = [name for name, _ in cli.FAMILIES]
    assert families[families.index("corrections") + 1] == "reports"
    assert dict(cli.FAMILIES)["reports"] is cli_reports and "reports" in cli.COMMANDS
    listed = list(SDK_COMMANDS)
    assert listed[listed.index("corrections") + 1] == "reports"
    assert len(SDK_COMMANDS["reports"]) <= 200
    for text in (cli_reports.__doc__ or "", SDK_COMMANDS["reports"]):
        assert "`loom report`" in text


def test_list_sends_each_flag_as_its_field_and_prints_one_line_a_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [
        _report("r-mem", assignee="human:mia", updated_at=EARLIER),
        _report(
            "r-doc",
            kind="outdated",
            state="taken",
            target_kind="document",
            target_key="docs/handbook.md",
            target_version=4,
        ),
        _report("r-none", kind="missing", target_kind="", target_key="", target_version=0),
        _report("r-hidden", target_kind="document", target_key="", target_version=0),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(rows))
    flags = ("--state", "open", "--state", "taken", "--kind", "incorrect", "--mine")
    code, out, err = _run(capsys, "list", *flags, "--limit", "5")
    assert (code, err) == (0, "")
    assert _cells(out) == [
        ["r-mem", "open", "incorrect", f"memory glossary/sla@{VERSION}", "human:mia", "2d"],
        ["r-doc", "taken", "outdated", "document docs/handbook.md@4", "-", "3h"],
        ["r-none", "open", "missing", "-", "-", "3h"],
        ["r-hidden", "open", "incorrect", "a document not named to you", "-", "3h"],
    ]
    # Each column starts where the widest cell above or below it lets it.
    assert len({line.index("  ", len("r-hidden")) for line in out.split("\n") if line}) == 1
    sent = {"states": ["open", "taken"], "kinds": ["incorrect"], "assigned_to_me": True, "limit": 5}
    assert server.calls == [(LIST, {**SCOPE, **sent})]
    code, _, _ = _run(capsys, "list", "--filed-by-me")
    assert code == 0 and server.calls[-1] == (LIST, {**SCOPE, "filed_by_me": True})
    # No flag has a default: the op's own (every state, its limit) decide.
    code, out, _ = _run(capsys, "list", "--json")
    assert code == 0 and server.calls[-1] == (LIST, SCOPE)
    assert [r["report_id"] for r in json.loads(out)["reports"]] == [r["report_id"] for r in rows]


def test_list_takes_the_ops_other_fields_as_tokens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    before = ("target_kind=memory", "target_key=glossary/sla")
    after = (f"target_version={VERSION}", "assignee=human:mia")
    code, _, err = _run(capsys, "list", *before, "--limit", "2", tail=after)
    assert (code, err) == (0, "")
    sent = {"target_kind": "memory", "target_key": "glossary/sla", "assignee": "human:mia"}
    # A memory version is above 2^53: it is sent as the text typed.
    assert server.calls == [(LIST, {**SCOPE, "limit": 2, **sent, "target_version": str(VERSION)})]


def test_list_folded_by_target_prints_one_line_a_reported_revision(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    memory = {"target_kind": "memory", "target_key": "glossary/sla", "target_version": VERSION}
    targets = [
        _target(
            **memory,
            target_agent="support",
            target_user_id="u1",
            target_session_id="-",
            report_count=3,
            reporter_count=2,
            run_count=1,
        ),
        _target(**memory, target_agent="cli", target_user_id="-", target_session_id="s9"),
        _target(
            target_kind="document",
            target_key="docs/handbook.md",
            target_version=4,
            last_reported_at=EARLIER,
        ),
        _target(target_kind="document", report_count=2, reporter_count=2, run_count=2),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(targets=targets))
    code, out, err = _run(capsys, "list", "group_by=target")
    assert (code, err) == (0, "")
    at = f"memory glossary/sla@{VERSION}"
    assert _cells(out) == [
        [f"{at} under support, user u1", "3 reports", "2 reporters", "1 run", "3h"],
        [f"{at} under cli, session s9", "1 report", "1 reporter", "0 runs", "3h"],
        ["document docs/handbook.md@4", "1 report", "1 reporter", "0 runs", "2d"],
        ["a document not named to you", "2 reports", "2 reporters", "2 runs", "3h"],
    ]
    assert server.calls == [(LIST, {**SCOPE, "group_by": ["target"]})]
    server.targets = []
    code, out, _ = _run(capsys, "list", "group_by=target")
    assert (code, out) == (0, "No reported revision in this namespace matches the filters.\n")


def test_an_empty_listing_says_so_and_a_cut_one_says_more_match(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, "list", "--state", "resolved")
    assert (code, err) == (0, "")
    assert out == "No report in this namespace matches the filters.\n"
    more = "more match than were listed: narrow the filters or raise --limit"
    # A cut page can hold no row: the server drops a row the caller may not know of.
    server.truncated = True
    code, out, _ = _run(capsys, "list")
    assert code == 0
    assert out.split("\n") == ["No report in this namespace matches the filters.", more, ""]
    code, out, _ = _run(capsys, "list", "group_by=target")
    assert code == 0
    assert out.split("\n") == [
        "No reported revision in this namespace matches the filters.",
        more,
        "",
    ]
    server.reports = {RID: _report()}
    code, out, _ = _run(capsys, "list", "--limit", "1")
    assert code == 0 and out.split("\n")[1:] == [more, ""]
    server.targets = [_target(target_kind="document", target_key="docs/a.md")]
    code, out, _ = _run(capsys, "list", "group_by=target")
    assert code == 0 and out.split("\n")[1:] == [more, ""]


def test_a_field_set_by_a_flag_and_a_token_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    for args, name in (
        (("--limit", "5", "limit=6"), "limit"),
        (("--state", "open", "states=taken"), "states"),
        (("namespace=other",), "namespace"),
        (("org=other",), "org"),
    ):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert err == f"loom reports list: {name} is set by a flag and by a field; give it once\n"
    assert server.calls == []
    # With no --org the token names the org, as on `loom call`.
    assert cli.main(["reports", "list", "--namespace", "team", "org=acme"]) == 0
    capsys.readouterr()
    assert server.calls == [(LIST, SCOPE)]
    assert "has no field 'bogus'" in _usage(capsys, "list", "bogus=1")
    assert "unrecognized arguments: bogus=1" in _usage(capsys, "show", RID, "bogus=1")
    assert len(server.calls) == 1


def test_show_prints_the_report_with_its_words_and_its_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    about_a_row = _report(
        version=7,
        state="resolved",
        assignee="human:mia",
        created_at=EARLIER,
        filed_by_me=True,
        run_id="run-9",
        target_agent="support",
        target_user_id="u1",
        target_session_id="-",
        suggested_correction="Say four hours.\nLink the contract.",
        evidence=["run:run-9", "gap:g1"],
        related=["r2", "r3"],
        reason="Fixed in the glossary.",
        resolution_revision="1765000000000000009",
    )
    search = {"request_id": "req-7f3a", "op": "memory.search", "abstain_code": "no_match"}
    search["hits"] = [{"kind": "memory", "key": "pricing/plan", "version": 5}]
    missing = _report(
        "r-none",
        version=2,
        kind="missing",
        state="resolved",
        target_kind="",
        target_key="",
        target_version=0,
        problem="Nothing says how refunds work.",
        resolution_revision="1765000000000000009",
        resolution_kind="memory",
        resolution_key="pricing/refunds",
        resolution_agent="support",
        search=search,
    )
    server = _wired(monkeypatch, tmp_path, _Server([about_a_row, missing]))
    code, out, err = _run(capsys, "show", RID)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        RID,
        "  state           resolved (version 7)",
        "  kind            incorrect",
        f"  target          memory glossary/sla revision {VERSION} (agent support, user u1)",
        "  reporter        human:ann (you)",
        "  assignee        human:mia",
        "  filed           2027-01-13T12:00:00 (2d ago)",
        "  last change     2027-01-15T09:00:00 (3h ago)",
        "  run             run-9",
        "  problem",
        "    The SLA is four hours, not eight.",
        "  suggested correction",
        "    Say four hours.",
        "    Link the contract.",
        "  evidence",
        "    run:run-9",
        "    gap:g1",
        "  related         r2, r3",
        "  reason          Fixed in the glossary.",
        "  resolution      revision 1765000000000000009",
        "",
    ]
    assert server.calls == [(GET, {**SCOPE, "report_id": RID})]
    # A report of missing knowledge: no target, what holds the knowledge now, the search.
    code, out, _ = _run(capsys, "show", "r-none")
    assert code == 0 and out.split("\n") == [
        "r-none",
        "  state           resolved (version 2)",
        "  kind            missing",
        "  target          -",
        "  reporter        human:ann",
        "  assignee        -",
        "  filed           2027-01-15T09:00:00 (3h ago)",
        "  last change     2027-01-15T09:00:00 (3h ago)",
        "  problem",
        "    Nothing says how refunds work.",
        "  resolution      memory pricing/refunds (agent support) revision 1765000000000000009",
        "  search          memory.search, request req-7f3a, 1 hit, abstain no_match",
        "",
    ]
    code, out, err = _run(capsys, "show", RID, "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"found": True, "report": about_a_row}


def test_show_says_when_the_words_are_withheld_and_when_the_target_changed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    withheld = _report(problem="", target_changed=True, target_readable=False)
    server = _wired(monkeypatch, tmp_path, _Server([withheld]))
    code, out, _ = _run(capsys, "show", RID)
    lines = out.split("\n")
    assert code == 0 and lines[3] == (
        f"  target          memory glossary/sla revision {VERSION}, changed since it was"
        " reported, not readable by you now"
    )
    at = lines.index("  problem")
    assert lines[at + 1 :] == [
        "    not shown: you cannot read the reported item as it was reported",
        "",
    ]
    hidden = {"target_kind": "document", "target_key": "", "target_version": 0}
    server.reports[RID] = _report(problem="Line one\x1b[31m\nline two", **hidden)
    code, out, _ = _run(capsys, "show", RID)
    lines = out.split("\n")
    assert code == 0 and lines[3] == "  target          a document not named to you"
    # A control character a reporter stored is shown, never sent to the terminal.
    assert lines[lines.index("  problem") + 1 :] == ["    Line one\\x1b[31m", "    line two", ""]


def test_show_of_an_id_that_is_not_found_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Server())
    for flags in ((), ("--json",)):
        code, out, err = _run(capsys, "show", RID, *flags)
        assert (code, out) == (1, "")
        assert err == f"loom reports show: {NOT_FOUND}\n"


@pytest.mark.parametrize(
    ("action", "wire"),
    [
        ("take", "take"),
        ("release", "release"),
        ("ask-evidence", "request_evidence"),
        ("resolve", "resolve"),
        ("dismiss", "dismiss"),
        ("reopen", "reopen"),
    ],
)
def test_each_action_reads_the_version_and_sends_it(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
    wire: str,
) -> None:
    held = _report(state="taken", assignee="human:bob")
    server = _wired(monkeypatch, tmp_path, _Server([held]))
    code, out, err = _run(capsys, action, RID, "--reason", "Seen in the contract.")
    assert (code, err) == (0, "")
    # The line names what the write replaced: a person sees whose report they took over.
    assert out == f"{MOVES[wire]}: {RID} (was taken, assigned to human:bob)\n"
    update = {**SCOPE, "report_id": RID, "action": wire, "expected_version": 3}
    assert server.calls == [
        (GET, {**SCOPE, "report_id": RID}),
        (UPDATE, {**update, "reason": "Seen in the contract."}),
    ]
    server.reports[RID] = _report(version=8)
    code, out, err = _run(capsys, action, RID, "--reason", "Seen.", "--json")
    assert (code, err) == (0, "")
    # The update's answer, not the read's.
    assert json.loads(out) == {"report_id": RID, "state": MOVES[wire], "version": 9}
    assert server.calls[-1] == (UPDATE, {**update, "expected_version": 8, "reason": "Seen."})
    if action in ("take", "release", "resolve"):
        code, out, _ = _run(capsys, action, RID)
        assert (code, out) == (0, f"{MOVES[wire]}: {RID} (was open)\n")
        assert server.calls[-1] == (UPDATE, {**update, "expected_version": 8})


def test_an_action_on_an_id_that_is_not_found_sends_no_update(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    for action in cli_reports.ACTIONS:
        code, out, err = _run(capsys, action, RID, "--reason", "Seen.")
        assert (code, out) == (1, "")
        assert err == f"loom reports {action}: {NOT_FOUND}\n"
    assert server.ops() == [GET] * 6


def test_an_action_is_not_sent_without_the_version_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an answer that holds no version leads to an update the server would
    apply whatever the report's version is."""
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    server.extra[GET] = {"report": {k: v for k, v in _report().items() if k != "version"}}
    code, out, err = _run(capsys, "take", RID)
    assert (code, out) == (1, "")
    assert err == "loom reports: the report read holds no version; nothing was written\n"
    assert server.ops() == [GET]


def test_dismiss_ask_evidence_and_reopen_need_a_reason(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    for action in ("dismiss", "ask-evidence", "reopen"):
        assert "--reason" in _usage(capsys, action, RID)
    assert server.calls == []


def test_resolve_sends_a_revision_or_a_reference_and_the_related_ids(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    update = {**SCOPE, "report_id": RID, "action": "resolve", "expected_version": 3}
    reference = ("--resolution-kind", "memory", "--resolution-key", "k", "--resolution-agent", "a")
    for flags, sent in (
        (("--revision", "1765000000000000009"), {"resolution_revision": "1765000000000000009"}),
        (reference, {"resolution_kind": "memory", "resolution_key": "k", "resolution_agent": "a"}),
        (("--related", "r2", "--related", "r3"), {"related": ["r2", "r3"]}),
        ((), {}),
    ):
        code, out, _ = _run(capsys, "resolve", RID, *flags)
        assert (code, out) == (0, f"resolved: {RID} (was open)\n")
        assert server.calls[-1] == (UPDATE, {**update, **sent})
    assert "--resolution-kind" in _usage(capsys, "resolve", RID, "--resolution-kind", "page")
    assert "--revision" in _usage(capsys, "take", RID, "--revision", "9")


def test_a_version_conflict_says_the_report_changed_and_is_not_sent_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    changed = {"code": "PRECONDITION_FAILED", "message": "the report changed"}
    server.refusals[UPDATE] = (409, changed)
    code, out, err = _run(capsys, "ask-evidence", RID, "--reason", "Which run?")
    assert (code, out) == (1, "")
    assert err == (
        "loom reports ask-evidence: the report changed after it was read; run"
        f' "loom reports show {RID} --namespace team --org acme" and try again\n'
    )
    assert server.ops() == [GET, UPDATE]
    # A 409 with another code is the server's own line: only the version check is the
    # conflict.
    server.refusals[UPDATE] = (409, {"code": "PINNED_CONFLICT", "message": "a pinned row"})
    code, out, err = _run(capsys, "take", RID)
    assert (code, out) == (1, "")
    assert err == "loom reports: [PINNED_CONFLICT] a pinned row\n"


def test_the_show_a_changed_report_names_carries_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom reports show` named for a report that changed leaves out the
    `--org` and `--server` the run was given: copied, it reads the default org on the
    default server, where the report is another one or none. Fails too when a run given
    neither prints one."""
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    changed = {"code": "PRECONDITION_FAILED", "message": "the report changed"}
    server.refusals[UPDATE] = (409, changed)
    given = ("--server", "https://loom.example")
    code, _, err = _run(capsys, "dismiss", RID, "--reason", "dup", tail=given)
    show = parsed(err.split('"')[1])
    assert code == 1
    assert (show.cmd, show.action, show.report_id, show.namespace) == (
        "reports",
        "show",
        RID,
        "team",
    )
    assert (show.org, show.server, show.profile) == ("acme", "https://loom.example", None)
    # A run given no session option.
    assert cli.main(["reports", "take", RID, "--namespace", "team"]) == 1
    assert f'run "loom reports show {RID} --namespace team" and' in capsys.readouterr().err


def test_a_refusal_prints_the_servers_code_and_reason_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    older = {"code": "VALIDATION_FAILED", "message": "the revision is not newer"}
    server.refusals[UPDATE] = (422, {**older, "reason": "not_newer"})
    code, out, err = _run(capsys, "resolve", RID, "--revision", "1")
    assert (code, out) == (1, "")
    assert err.splitlines() == [
        "loom reports: [VALIDATION_FAILED] the revision is not newer",
        "  reason: not_newer",
    ]
    server.calls.clear()
    server.refusals[UPDATE] = (403, {"code": "AUTH_INSUFFICIENT", "message": "admin only"})
    code, out, err = _run(capsys, "take", RID)
    assert (code, out) == (1, "") and "[AUTH_INSUFFICIENT] admin only" in err
    assert server.ops() == [GET, UPDATE] and BEARER not in err
    # The same code on `file` has another cause: the server's line, not the conflict's.
    moved = {"code": "PRECONDITION_FAILED", "message": "the target is not the version you read"}
    server.refusals[SUBMIT] = (409, moved)
    code, out, err = _run(capsys, "file", "--kind", "incorrect", "--problem", "Wrong.")
    assert (code, out) == (1, "")
    assert err == "loom reports: [PRECONDITION_FAILED] the target is not the version you read\n"
    server.refusals[EVIDENCE] = (404, {"code": "RESOURCE_NOT_FOUND", "message": "no report"})
    code, out, err = _run(capsys, "evidence", RID, "--run", "r1")
    assert (code, out) == (1, "") and "[RESOURCE_NOT_FOUND] no report" in err
    assert BEARER not in err


def test_evidence_sends_run_or_ref_references(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    code, out, err = _run(capsys, "evidence", RID, "--run", "r1", "--run", "run:r2")
    assert (code, out, err) == (0, f"taken: {RID}\n", "")
    added = {**SCOPE, "report_id": RID}
    # One call and no read: the op takes no version.
    assert server.calls == [(EVIDENCE, {**added, "evidence": ["run:r1", "run:r2"]})]
    refs = ["gap:g1", "schema_check:6f1c2f0e-7b0a-4c59-9d0e-2a4c8f1e5b77"]
    code, _, _ = _run(capsys, "evidence", RID, "--ref", refs[0], "--ref", refs[1])
    assert code == 0 and server.calls[-1] == (EVIDENCE, {**added, "evidence": refs})
    assert "not allowed with" in _usage(capsys, "evidence", RID, "--run", "r1", "--ref", "gap:g")
    assert "one of the arguments --run --ref is required" in _usage(capsys, "evidence", RID)
    assert len(server.calls) == 2


def test_file_sends_the_report_and_reads_the_problem_from_a_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    about = ("--target-kind", "memory", "--target-key", "glossary/sla")
    words = "The SLA is four hours, not eight."
    row = ("agent=support", f"target_version={VERSION}")
    code, out, err = _run(capsys, "file", "--kind", "incorrect", *about, "--problem", words, *row)
    assert (code, out, err) == (0, "open: rep-new\n", "")
    target = {"target_kind": "memory", "target_key": "glossary/sla"}
    # The row is read under the agent the token names, and its version stays text.
    target |= {"agent": "support", "target_version": str(VERSION)}
    assert server.calls == [(SUBMIT, {**SCOPE, "kind": "incorrect", **target, "problem": words})]
    note = tmp_path / "problem.txt"
    note.write_text("Two lines\nof a problem.\n\n", encoding="utf-8")
    missing = ("file", "--kind", "missing", "--suggest", "@handbook")
    code, out, _ = _run(capsys, *missing, "--problem", f"@{note}")
    assert (code, out) == (0, "open: rep-new\n")
    # The file's text less one trailing newline; a suggestion is sent as typed.
    sent = {"problem": "Two lines\nof a problem.\n", "suggested_correction": "@handbook"}
    assert server.calls[-1] == (SUBMIT, {**SCOPE, "kind": "missing", **sent})
    code, out, err = _run(capsys, *missing, "--problem", f"@{tmp_path / 'absent.txt'}")
    assert (code, out) == (2, "")
    assert err.startswith("loom reports file: problem: cannot read ")
    code, out, err = _run(capsys, *missing, "--problem", words, "problem=other")
    assert (code, out) == (2, "")
    assert err == "loom reports file: problem is set by a flag and by a field; give it once\n"
    assert len(server.calls) == 2
    # A report filed before is answered in the state it is in now.
    server.extra[SUBMIT] = {"state": "taken"}
    code, out, _ = _run(capsys, *missing, "--problem", words)
    assert (code, out) == (0, "taken: rep-new\n")
    assert "--kind" in _usage(capsys, "file", "--problem", words)
    assert "--problem" in _usage(capsys, "file", "--kind", "missing")


def test_notes_go_to_standard_error_and_json_is_the_answer_unchanged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_report()]))
    notes = {"ignored_args": ["group_by"], "degraded": ["reports: partial \x1b[31m"]}
    said = "not applied by the server: group_by\ndegraded: reports: partial \\x1b[31m\n"
    # A server a release behind does not fold the listing: it answers the reports, and
    # they print as reports.
    server.lacks = {"group_by"}
    server.extra[LIST] = {"degraded": notes["degraded"]}
    server.targets = [_target(target_kind="document", target_key="docs/a.md")]
    code, out, err = _run(capsys, "list", "group_by=target", "target_kind=memory")
    assert (code, err) == (0, said)
    assert _cells(out) == [[RID, "open", "incorrect", f"memory glossary/sla@{VERSION}", "-", "3h"]]
    code, out, err = _run(capsys, "list", "group_by=target", "target_kind=memory", "--json")
    assert (code, err) == (0, "")
    assert {name: json.loads(out)[name] for name in notes} == notes
    file = ("file", "--kind", "missing", "--problem", "Nothing says it.")
    for op, argv in ((GET, ("show", RID)), (UPDATE, ("take", RID)), (SUBMIT, file)):
        server.extra[op] = {"ignored_args": ["zzz"]}
        code, out, err = _run(capsys, *argv)
        assert code == 0 and out and err == "not applied by the server: zzz\n"
        code, out, err = _run(capsys, *argv, "--json")
        assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["zzz"]


def test_the_flag_choices_are_the_wire_models_values() -> None:
    assert cli_reports.STATES == get_args(ReportStateWire)
    assert cli_reports.KINDS == get_args(ReportKindWire)
    assert set(cli_reports.ACTIONS.values()) == set(get_args(ReportActionWire)) == set(MOVES)
    assert cli_reports.TARGET_KINDS == tuple(k for k in get_args(TargetKindWire) if k)
    assert cli_reports.RESOLUTION_KINDS == tuple(k for k in get_args(ResolutionKindWire) if k)
