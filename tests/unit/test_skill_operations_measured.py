"""The operations report, measured over every skill folder this repository tracks.

`skill.check`, `skill.save` and `skill.get` answer the operations and MCP tools a
skill's text names. The repository's own skills are the nearest real texts: each is
run through the report as the server builds it, and every name it answers is compared
with `LABELS`, where a person has said whether the text means that name as an
operation. The names the report does not see, because they stand outside a code span
or behind a host's prefix, are found with the report's own patterns and labelled too.

A skill text that names something new fails here until the name is labelled, and
`docs/architecture/skills.md` states the counts: the page is held to this table.

The same table holds the arguments the check reports of each text's example calls
(`unknown_argument`): a repository skill that starts to pass an argument its operation
does not take fails here until the text is corrected or the pair is listed.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import cache
from itertools import combinations

import pytest

from server.identity.app.skills import operations_report, taken_arguments
from server.identity.domain import skill_format as sf
from server.identity.domain.skill_arguments import argument_findings
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests.unit.test_skill_format_repository_folders import _packages
from tests.unit.tracked_files import ROOT

Files = list[tuple[str, str]]

GROUPS = frozenset(name.split(".")[0] for name in OPERATIONS_BY_NAME)
# A tool name behind a host's prefix (`mcp__<server>__loom_search`): `sf._TOOL` needs a
# word boundary before `loom_`, which an underscore is not. A letter follows `loom_`, so
# a server named `loom` (`mcp__loom__loom_search`) gives the tool's name too.
_PREFIXED = re.compile(r"(?<=__)loom_[a-z][a-z_]*\b")

PAGE = ROOT / "docs" / "architecture" / "skills.md"
HEADING = "### Measured on the repository's skills"
COLUMNS = ["Skill text", "Names answered", "False matches", "Misses", "Not served"]

# The names a repository skill gives whose `known` depends on `mcp_code_upload_tools`.
# The page's counts are those of the default, off; a name here is named on the page.
KNOWN_ONLY_WITH_CODE_UPLOAD_TOOLS: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Text:
    """The labels of one skill text. A name is in at most one set.

    `operation`: an answered name the text means as that Loom operation or MCP tool. A
    name the build lacks belongs here only when the text means an operation or tool;
    it then counts as not served.
    `not_an_operation`: an answered name that is a false match.
    `missed`: a name outside a code span that the text means as an operation or tool.
    `not_missed`: a name outside a code span that is no operation.
    `arguments`: the `(operation, argument)` pairs the check reports of the text's
    example calls, each an argument the operation does not take.
    """

    operation: frozenset[str] = frozenset()
    not_an_operation: frozenset[str] = frozenset()
    missed: frozenset[str] = frozenset()
    not_missed: frozenset[str] = frozenset()
    arguments: frozenset[tuple[str, str]] = frozenset()


def _names(*lines: str) -> frozenset[str]:
    return frozenset(" ".join(lines).split())


# One entry a skill text, keyed by its folder. A known name is `operation` unless its
# span uses the name for something else; each `not_an_operation` says which kind of
# false match it is.
LABELS: dict[str, Text] = {
    ".claude/skills/loom-address-review": Text(),
    ".claude/skills/loom-bench": Text(
        operation=_names("code.grep"),
    ),
    ".claude/skills/loom-change": Text(),
    ".claude/skills/loom-debug": Text(
        operation=_names("memory.search ops.health"),
    ),
    ".claude/skills/loom-deploy": Text(),
    ".claude/skills/loom-dev-setup": Text(),
    ".claude/skills/loom-file-issue": Text(
        # `memory.search` stands in an example issue title, which is about that op.
        operation=_names(
            "memory.search loom_code_bisect_candidates tracker.duplicate_check loom_op"
        ),
    ),
    ".claude/skills/loom-investigate-ci": Text(),
    ".claude/skills/loom-pre-push": Text(),
    ".claude/skills/loom-release": Text(),
    ".claude/skills/loom-review": Text(),
    ".claude/skills/loom-ship-pr": Text(),
    ".claude/skills/loom-writing": Text(),
    "integrations/claude-code-plugin/skills/improve-loom-for-my-repo": Text(
        operation=_names("code.index_status code.repos code.symbol"),
        # A wildcard: `loom_code_*`, every code tool.
        not_an_operation=_names("loom_code_"),
    ),
    "integrations/claude-code-plugin/skills/loom-code": Text(
        operation=_names(
            "code.callers code.diagram code.enclosing code.grep code.history code.impact",
            "code.outline code.pr_check code.read code.rename_plan code.repos code.search",
            "code.symbol code.test_gate code.trace code.verify question.ask run.intent",
            "loom_code_ask loom_code_callers loom_code_context_pack loom_code_enclosing",
            "loom_code_grep loom_code_impact loom_code_outline loom_code_rename_plan",
            "loom_code_search loom_code_symbol loom_op",
        ),
    ),
    "integrations/claude-code-plugin/skills/loom-memory": Text(
        operation=_names(
            "blacklist.add code.repos conflicts.resolve context.offload context.pack",
            "decision.record knowledge.corrections.open knowledge.covering knowledge.delete",
            "knowledge.get knowledge.reports.submit knowledge.search knowledge.synthesize",
            "knowledge.upsert memory.apply_everywhere memory.delete memory.get memory.get_by_id",
            "memory.health memory.history memory.link memory.list memory.move",
            "memory.record.write memory.set memory.set_from_messages memory.update",
            "memory.update_by_id memory.verify memory_schema.register namespace.audit",
            "namespace.browse namespace.guide_get namespace.guide_set namespace.validate",
            "policy.check search.query tracker.duplicate_check working_memory.set",
            "loom_memory_delete loom_memory_get loom_memory_set loom_memory_update loom_op",
            "loom_search",
        ),
        # An example value: a memory key that carries its project's name.
        not_an_operation=_names("loom_deploy_window"),
    ),
    "integrations/claude-code-plugin/skills/loom-mentor": Text(
        operation=_names(
            "code.bisect_candidates code.blame_range code.callers code.grep code.history",
            "code.impact code.outline code.pr_check code.repos code.search code.symbol",
            "code.test_gate code.trace conflicts.allowlist_remove conflicts.list conflicts.resolve",
            "connection.list",
            "context.fetch context.offload context.pack decision.outcome decision.precedents",
            "decision.record facts.path facts.traverse knowledge.corrections.cancel",
            "knowledge.corrections.checkpoint knowledge.corrections.close",
            "knowledge.corrections.list knowledge.corrections.open knowledge.get",
            "knowledge.reports.evidence knowledge.reports.get knowledge.reports.list",
            "knowledge.search knowledge.source.list knowledge.source.update",
            "knowledge.suites.add_draft knowledge.upsert memory.aggregate memory.amend",
            "memory.ask memory.brief memory.changes memory.definitions.disputes memory.get",
            "memory.history memory.link memory.list memory.record.query",
            "memory.record.write memory.related memory.search memory.set memory_schema.register",
            "mentor.brief namespace.audit namespace.history_coverage namespace.validate",
            "observe.record procedure.add",
            "procedure.match procedure.record_run run.begin run.complete run.get task.get",
            "task.list tracker.binding tracker.duplicate_check tracker.flaky tracker.item",
            "tracker.similar tracker.source.list tracker.test_signal working_memory.set",
            "loom_code_bisect_candidates loom_code_impact loom_code_pr_check loom_code_search",
            "loom_code_symbol loom_op loom_search loom_tracker_similar",
        ),
    ),
    "integrations/claude-code-plugin/skills/loom-optimize": Text(
        operation=_names(
            "context.offload context.pack knowledge.upsert memory.delete memory.get memory.move",
            "memory.record.write memory.search memory.update_by_id memory_schema.register",
            "mentor.brief namespace.audit working_memory.set loom_op",
        ),
    ),
    "integrations/claude-code-plugin/skills/loom-promote": Text(),
    "integrations/claude-code-plugin/skills/loom-session": Text(),
    "integrations/claude-code-plugin/skills/loom-setup": Text(
        operation=_names("code.repo.set_documents loom_code_search"),
    ),
    "integrations/claude-code-plugin/skills/loom-status": Text(
        operation=_names("memory.get"),
    ),
    "integrations/claude-code-plugin/skills/loom-switch": Text(),
    # The served copy tells the agent to pass the id `run.begin` returned.
    "server/transport/served_skills/loom-code": Text(
        operation=_names(
            "code.callers code.diagram code.enclosing code.grep code.history code.impact",
            "code.outline code.pr_check code.read code.rename_plan code.repos code.search",
            "code.symbol code.test_gate code.trace code.verify question.ask run.begin",
            "run.intent loom_code_ask loom_code_callers loom_code_context_pack",
            "loom_code_enclosing loom_code_grep loom_code_impact loom_code_outline",
            "loom_code_rename_plan loom_code_search loom_code_symbol loom_op",
        ),
    ),
    # The served copy drops the plugin's passages, and `code.repos` with them.
    "server/transport/served_skills/loom-memory": Text(
        operation=_names(
            "blacklist.add conflicts.resolve context.offload context.pack decision.record",
            "knowledge.corrections.open knowledge.covering knowledge.delete knowledge.get",
            "knowledge.reports.submit knowledge.search knowledge.synthesize knowledge.upsert",
            "memory.apply_everywhere memory.delete memory.get memory.get_by_id memory.health",
            "memory.history memory.link memory.list memory.move",
            "memory.record.write memory.set",
            "memory.set_from_messages memory.update memory.update_by_id memory.verify",
            "memory_schema.register namespace.audit namespace.browse namespace.guide_get",
            "namespace.guide_set namespace.validate policy.check search.query",
            "tracker.duplicate_check working_memory.set loom_memory_delete loom_memory_get",
            "loom_memory_set loom_memory_update loom_op loom_search",
        ),
        # An example value, as in the plugin's text.
        not_an_operation=_names("loom_deploy_window"),
    ),
    "skills/loom": Text(
        operation=_names(
            "blacklist.add blacklist.list code.ask code.bisect_candidates code.callees",
            "code.callers code.context_pack code.grep code.impact code.pr_check code.search",
            "code.symbol collection.create collection.list conflicts.list conflicts.resolve",
            "context.fetch context.offload context.pack conversation.append conversation.search",
            "conversation.threads decision.outcome decision.precedents decision.record",
            "erasure.request erasure.status facts.list facts.path facts.related facts.traverse",
            "grants.create grants.invite grants.list grants.pending_for_me knowledge.add",
            "knowledge.bulk_add knowledge.corrections.cancel knowledge.corrections.checkpoint",
            "knowledge.corrections.close knowledge.corrections.get knowledge.corrections.list",
            "knowledge.corrections.open",
            "knowledge.get knowledge.list knowledge.outline knowledge.reports.evidence",
            "knowledge.reports.get knowledge.reports.list knowledge.reports.submit",
            "knowledge.search knowledge.suites.add_draft",
            "knowledge.synthesize knowledge.upsert learnings.list memory.amend memory.ask",
            "memory.brief memory.bulk_get memory.changes memory.definitions.disputes",
            "memory.delete memory.get memory.history memory.instructions_plan",
            "memory.lineage memory.link",
            "memory.list memory.move memory.pin memory.provenance memory.record.conflicts",
            "memory.record.history memory.record.query memory.record.write memory.related",
            "memory.search memory.set memory.set_from_messages memory.timeline memory.update",
            "memory.update_by_id memory.verify memory_schema.propose memory_schema.register",
            "mentor.brief mentor.guide namespace.audit namespace.guide_get",
            "namespace.guide_history namespace.guide_set namespace.history_coverage",
            "namespace.list_mine namespace.validate",
            "observe.record ops.capabilities policy.check procedure.add procedure.evolve",
            "procedure.match procedure.record_run procedure.revise profile.append",
            "profile.render profile.replace profile.set profile.structured run.begin",
            "run.complete run.get run.list search.query session.brief_get session.brief_list",
            "session.brief_save task.complete task.create task.heartbeat task.pull task.updates",
            "tracker.duplicate_check tracker.flaky tracker.item tracker.similar",
            "tracker.test_signal working_memory.append working_memory.delete working_memory.get",
            "working_memory.render working_memory.replace working_memory.set loom_memory_set",
            "loom_op loom_search",
        ),
    ),
    # The three portable copies add a connection check, which names `mentor.guide`.
    "skills/loom-code": Text(
        operation=_names(
            "code.callers code.diagram code.enclosing code.grep code.history code.impact",
            "code.outline code.pr_check code.read code.rename_plan code.repos code.search",
            "code.symbol code.test_gate code.trace code.verify mentor.guide question.ask",
            "run.begin run.intent loom_code_ask",
            "loom_code_callers loom_code_context_pack loom_code_enclosing loom_code_grep",
            "loom_code_impact loom_code_outline loom_code_rename_plan loom_code_search",
            "loom_code_symbol loom_op",
        ),
    ),
    "skills/loom-memory": Text(
        operation=_names(
            "blacklist.add code.repos conflicts.resolve context.offload context.pack",
            "decision.record knowledge.corrections.open knowledge.covering knowledge.delete",
            "knowledge.get knowledge.reports.submit knowledge.search knowledge.synthesize",
            "knowledge.upsert memory.apply_everywhere memory.delete memory.get memory.get_by_id",
            "memory.health memory.history memory.link memory.list memory.move",
            "memory.record.write memory.set memory.set_from_messages memory.update",
            "memory.update_by_id memory.verify memory_schema.register mentor.guide",
            "namespace.audit namespace.browse namespace.guide_get namespace.guide_set",
            "namespace.validate policy.check search.query tracker.duplicate_check",
            "working_memory.set loom_memory_delete loom_memory_get loom_memory_set",
            "loom_memory_update loom_op loom_search",
        ),
        # An example value, as in the plugin's text.
        not_an_operation=_names("loom_deploy_window"),
    ),
    "skills/loom-status": Text(
        operation=_names("memory.get mentor.guide namespace.list_mine loom_op loom_search"),
    ),
}

_PLUGIN = "integrations/claude-code-plugin/skills"

# A tracked folder that is a copy of another, with the folder whose labels it shares: a
# copy is counted once. A copy that answers other names is no mirror and has its own
# entry in `LABELS`.
MIRRORS: dict[str, str] = {
    **{
        f"integrations/codex-plugin/skills/{name}": f"{_PLUGIN}/{name}"
        for name in (
            "improve-loom-for-my-repo",
            "loom-code",
            "loom-memory",
            "loom-mentor",
            "loom-optimize",
            "loom-promote",
            "loom-session",
            "loom-setup",
            "loom-status",
            "loom-switch",
        )
    },
}


@cache
def _folders() -> dict[str, Files]:
    return _packages()


def _answered(files: Files, *, code_upload_tools: bool = False) -> dict[str, bool]:
    """Each name the report answers for a package, with its `known`. The setting the
    report depends on is an argument, never the process's."""
    report = operations_report(
        sf.package_mentions(files, GROUPS), OPERATIONS_BY_NAME, code_upload_tools=code_upload_tools
    )
    return {entry.name: entry.known for entry in report}


def _arguments(files: Files, *, code_upload_tools: bool = False) -> set[tuple[str, ...]]:
    """Each `(operation, argument)` pair the check reports of a package's example calls.
    It calls the rule itself, so a folder the package rules refuse is measured too."""
    taken = taken_arguments(OPERATIONS_BY_NAME, code_upload_tools=code_upload_tools)
    # A message quotes the two names in backticks, after the file and the line.
    return {tuple(n.message.split("`")[1::2]) for n in argument_findings(files, taken)}


def _outside(files: Files) -> set[str]:
    """The names of a package's Markdown files that the report does not answer: its own
    two patterns run over every line, and a tool name behind a host's prefix."""
    found: set[str] = set()
    for path, text in files:
        if not path.lower().endswith(".md"):
            continue
        for line in text.splitlines():
            found.update(n for n in sf._DOTTED.findall(line) if n.split(".")[0] in GROUPS)
            found.update(sf._TOOL.findall(line))
            found.update(_PREFIXED.findall(line))
    return found - _answered(files).keys()


def _counts(folder: str) -> tuple[int, int, int, int]:
    """Names answered, false matches, misses and names not served, for a labelled text."""
    text = LABELS[folder]
    known = _answered(_folders()[folder])
    not_served = sum(1 for name in text.operation if not known.get(name, True))
    answered = len(text.operation) + len(text.not_an_operation)
    return answered, len(text.not_an_operation), len(text.missed), not_served


def _rows() -> list[list[str]]:
    """The page's table: a row for each text with a count above zero, by path, then the
    total."""
    counts = {folder: _counts(folder) for folder in sorted(LABELS)}
    rows = [[f"`{folder}`", *map(str, c)] for folder, c in counts.items() if any(c)]
    total = [sum(column) for column in zip(*counts.values(), strict=True)]
    return [*rows, ["Total", *map(str, total)]]


def _sentence() -> str:
    empty = sum(1 for folder in LABELS if not any(_counts(folder)))
    return (
        f"{len(LABELS)} skill texts are measured; {empty} of them name no operation and have "
        f"no row. {len(MIRRORS)} more folders are copies that answer the same names as a text "
        "above and are counted once."
    )


def _page_section() -> str:
    page = PAGE.read_text(encoding="utf-8")
    assert HEADING in page, f"{PAGE.name} lacks the section {HEADING!r}"
    return re.split(r"^#{2,3} ", page.split(HEADING, 1)[1], maxsplit=1, flags=re.MULTILINE)[0]


def _page_rows(section: str) -> list[list[str]]:
    table = [line for line in section.splitlines() if line.startswith("|")]
    cells = [[cell.strip() for cell in line.strip("|").split("|")] for line in table]
    assert cells[0] == COLUMNS, cells[0]
    return cells[2:]  # past the header and the rule under it


def test_every_tracked_skill_folder_is_in_the_table() -> None:
    tracked = set(_folders())
    both = LABELS.keys() & MIRRORS.keys()
    assert not both, f"labelled and listed as a mirror: {sorted(both)}"
    listed = LABELS.keys() | MIRRORS.keys()
    assert listed == tracked, f"label or mirror these, or drop them: {sorted(listed ^ tracked)}"
    unlabelled = set(MIRRORS.values()) - LABELS.keys()
    assert not unlabelled, f"a mirror names a folder with no labels: {sorted(unlabelled)}"


def test_every_answered_name_is_labelled() -> None:
    wrong: dict[str, dict[str, list[str]]] = {}
    for folder, text in LABELS.items():
        answered = set(_answered(_folders()[folder]))
        labelled = text.operation | text.not_an_operation
        sets = (text.operation, text.not_an_operation, text.missed, text.not_missed)
        twice = set().union(*(a & b for a, b in combinations(sets, 2)))
        if answered != labelled or twice:
            wrong[folder] = {
                "label as operation or not_an_operation": sorted(answered - labelled),
                "no longer answered": sorted(labelled - answered),
                "carries two labels": sorted(twice),
            }
    assert not wrong, wrong


def test_every_name_outside_a_code_span_is_labelled() -> None:
    wrong: dict[str, dict[str, list[str]]] = {}
    for folder, text in LABELS.items():
        outside = _outside(_folders()[folder])
        labelled = text.missed | text.not_missed
        if outside != labelled:
            wrong[folder] = {
                "label as missed or not_missed": sorted(outside - labelled),
                "no longer in the text": sorted(labelled - outside),
            }
    assert not wrong, wrong


def test_missed_names_stay_missed() -> None:
    # A miss the report starts to answer is a miss no longer: the count is corrected.
    answered = {
        folder: sorted(text.missed & _answered(_folders()[folder]).keys())
        for folder, text in LABELS.items()
    }
    assert not any(answered.values()), {f: names for f, names in answered.items() if names}


def test_a_mirror_answers_the_names_of_its_text() -> None:
    folders = _folders()
    for copy, source in MIRRORS.items():
        assert _answered(folders[copy]) == _answered(folders[source]), (
            f"{copy} answers other names than {source}: give it its own entry in LABELS"
        )
        assert _outside(folders[copy]) == _outside(folders[source]), copy


def test_repository_skills_report_the_expected_arguments() -> None:
    folders = _folders()
    wrong: dict[str, dict[str, list[tuple[str, ...]]]] = {}
    for folder in sorted(LABELS.keys() | MIRRORS.keys()):
        expected = set(LABELS[MIRRORS.get(folder, folder)].arguments)
        reported = _arguments(folders[folder])
        if reported != expected:
            wrong[folder] = {
                "correct the text, or list in arguments": sorted(reported - expected),
                "no longer reported": sorted(expected - reported),
            }
    assert not wrong, wrong
    # The rule is live on these texts: the same call with an argument its operation
    # lacks is reported.
    call = '`loom_op {op: "memory.update", arguments: {memory_key: "a", pinned: true}}`\n'
    assert _arguments([("SKILL.md", call)]) == {("memory.update", "pinned")}


def test_page_counts_equal_the_table() -> None:
    section, rows, sentence = _page_section(), _rows(), _sentence()
    expected = "\n".join("| " + " | ".join(row) + " |" for row in rows)
    assert _page_rows(section) == rows, f"the table of {PAGE.name} should hold:\n{expected}"
    assert sentence in section, f"{PAGE.name} should say: {sentence}"
    for name in KNOWN_ONLY_WITH_CODE_UPLOAD_TOOLS:
        assert f"`{name}`" in section, f"{PAGE.name} does not name {name}"


def test_counts_do_not_move_with_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    moved: set[str] = set()
    for folder in LABELS:
        off = _answered(_folders()[folder])
        on = _answered(_folders()[folder], code_upload_tools=True)
        assert off.keys() == on.keys(), folder
        moved |= {name for name in off if off[name] != on[name]}
    assert moved == KNOWN_ONLY_WITH_CODE_UPLOAD_TOOLS

    # The helper reads its argument, never the process's setting: a text that names an
    # upload tool is answered by the argument alone.
    upload = [("SKILL.md", "Upload with `loom_code_scip_ingest`.\n")]
    by_argument = {}
    for value in (False, True):
        monkeypatch.setattr(settings, "mcp_code_upload_tools", value)
        by_argument[value] = (_answered(upload), _answered(upload, code_upload_tools=True))
    assert by_argument[False] == by_argument[True]
    assert by_argument[False] == (
        {"loom_code_scip_ingest": False},
        {"loom_code_scip_ingest": True},
    )


def test_the_patterns_are_the_reports_own() -> None:
    sentence = "Then memory.get reads it, not docs/memory.set or other.read."
    prefixed = ("mcp__server__loom_search", "mcp__loom__loom_op")
    files = [
        (
            "SKILL.md",
            f"Save with `memory.set`.\n{sentence}\n"
            f"{prefixed[0]} finds it.\n{prefixed[1]} calls the rest.\n",
        )
    ]
    assert set(_answered(files)) == {"memory.set"}
    # A server named `loom` gives a prefix that ends in `loom__`: the name found is still
    # the tool's, with no part of the prefix.
    assert _outside(files) == {"memory.get", "loom_search", "loom_op"}
    assert _PREFIXED.findall("mcp__loom__loom_search") == ["loom_search"]
    # The same sentence as a code span: the report answers the names the scan found in
    # it, so the scan cannot drift from the report's patterns.
    spanned = sf.operation_mentions(f"```\n{sentence}\n```", GROUPS)
    assert {m.name for m in spanned} == _outside(files) - {"loom_search", "loom_op"}
    # Behind a host's prefix the report sees no tool, in a code span or outside one.
    for name in prefixed:
        assert not sf.operation_mentions(f"`{name}`", GROUPS)
