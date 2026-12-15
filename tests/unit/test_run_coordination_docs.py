"""The run coordination pages against the code: each page's table of every action on
every surface names operations or admin routes, MCP tools, SDK methods, commands and
dashboard controls that exist; its "Before you start" table lists its capabilities; every
run setting the pages name exists."""

from __future__ import annotations

import argparse
import importlib
import re
from collections.abc import Callable
from pathlib import Path

import pytest

from server.operations.dashboard import NOT_IN_DASHBOARD
from server.operations.reach_manifest import STATIC_REACH
from server.operations.registry import OPERATIONS_BY_NAME
from server.operations.toolsets import _MCP_HIDDEN_OPS, CURATED_TOOLSETS, op_toolsets
from server.settings import Settings
from server.settings._env import NON_SETTINGS_ENV
from server.settings._live import is_live
from tests.unit._docs_tables import (
    cli_commands,
    cli_help,
    code_spans,
    ops_in,
    section,
    table,
    ts_methods,
)

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
PAGES = {
    "runs": DOCS / "features" / "runs.md",
    "history": DOCS / "features" / "code-index" / "history-and-prs.md",
}
SURFACES = {
    "runs": "## Every action on every surface",
    "history": "## Every action on every surface",
}
COLUMNS = [
    "Action",
    "Op and fields",
    "MCP",
    "Python SDK",
    "TypeScript SDK",
    "CLI",
    "Dashboard",
    "Claude Code plugin",
    "Codex plugin",
]
# Each page's actions in order; a change that adds a way to act appends its row.
ACTIONS: dict[str, list[str]] = {
    "runs": [
        "Begin a run with repository, branch, head, task and presence",
        "Report live state, waits, checks, commits and a pull request",
        "Read one run",
        "Report checks from CI",
        "List active runs with their state",
        "Change the deployment's run settings",
        "Record what a run is changing and hear of overlaps",
        "Find the runs of a pull request",
        "Close a run with a summary, checks and commits",
        "Fill a run's summary from a saved brief",
        "Choose who sees a run's presence",
        "Compare runs",
    ],
    "history": [
        "Read a review brief in call order",
        "List the runs linked to merged pull requests",
        "Review an open pull request with its runs' evidence",
        "Why a line exists",
        "Catch up on an area",
        "Mark an area as caught up",
    ],
}
BEFORE = {"runs": "## Before you start", "history": "## Before you start"}
BEFORE_COLUMNS = ["Capability", "Needs", "Without it"]
# The row both pages hold for reading another person's run in full.
FULL_RUN_ROW = "Across people: a teammate's run in full (goal, summary, decisions, commands)"
BEFORE_ROWS: dict[str, list[str]] = {
    "runs": [
        "Live state of a run",
        "Radius overlaps and `changed_on_trunk`",
        "Commits and PRs linked to merged pull requests",
        "Runs of a PR by number",
        "Across people: overlaps with a teammate's run in a namespace you do not read",
        FULL_RUN_ROW,
    ],
    "history": [
        "Reading order of a review brief",
        "Why a line exists",
        "Catch up on an area",
        FULL_RUN_ROW,
    ],
}
# The hand-written Python SDK classes a cell may name, by module.
PY_CLASSES = {
    "RunClient": "loom.run",
    "RunScope": "loom.run",
    "DeploymentClient": "loom.deployment",
    "CodeClient": "loom.code",
}
# The sentences the pages quote, each printed by a surface as one literal.
SURFACE_SENTENCES = (
    "No run you can read is linked. Runs are shared through a team namespace or a grant.",
    "No run you can read has this id.",
    "Couldn't read this run's live state.",
    "Written when the run ends.",
    "Not recorded: conversation recording is off for this session.",
    "No summary recorded.",
    "Couldn't read this run's checks, or which requirements they cover.",
    "Edited paths are kept for 30 days.",
    "It waits on a question in an inbox you do not read.",
    "PR history is off on this deployment: an operator sets LOOM_CODE_PR_HISTORY_ENABLED=true.",
)
# Where a surface prints them: the Python SDK's commands, the dashboard and the plugin.
_SURFACE_SOURCES = (
    ROOT / "sdk" / "python" / "loom",
    ROOT / "frontend" / "src",
    ROOT / "integrations" / "claude-code-plugin",
)
_ARCHITECTURE = DOCS / "architecture" / "run-coordination.md"
_HOOKS = ROOT / "integrations" / "claude-code-plugin" / "hooks" / "HOOKS.md"
# The dashboard's sidebar, which names each admin page, and the client of its admin routes.
_SIDEBAR = ROOT / "frontend" / "src" / "layout" / "Sidebar.tsx"
_ADMIN_API = ROOT / "frontend" / "src" / "api" / "admin.ts"
# The use-case page, which links each feature page's table, and the loop example it holds.
USE_CASE = DOCS / "use-cases" / "parallel-coding-agents.md"
_LOOP_EXAMPLE = ROOT / "examples" / "run_coordination_loop.py"


def _rows(page: str) -> list[dict[str, str]]:
    return table(PAGES[page], SURFACES[page], COLUMNS)


def _route(row: dict[str, str]) -> str:
    """The admin route a row's op cell starts with, or "" for a row of operations."""
    first = next(iter(code_spans(row["Op and fields"])), "")
    return first if first.startswith("/v1/") else ""


def _op_rows() -> list[tuple[str, dict[str, str], str]]:
    """Every row that names an operation, with its page and that operation."""
    out = []
    for page in ACTIONS:
        for row in _rows(page):
            ops = ops_in(row["Op and fields"])
            if ops and not row["Op and fields"].startswith("None") and not _route(row):
                out.append((page, row, ops[0]))
    return out


def _route_rows() -> list[tuple[dict[str, str], str]]:
    """Every row whose action takes an admin route, with that route."""
    return [(row, route) for page in ACTIONS for row in _rows(page) if (route := _route(row))]


def _assert_python_methods(action: str, cell: str) -> None:
    calls = re.findall(r"`(\w+)\.(\w+)\(\.\.\.\)`", cell)
    assert calls, f"{action}: the Python cell names no method"
    for owner, method in calls:
        assert owner in PY_CLASSES, f"{action}: {owner} is not a documented class"
        cls = getattr(importlib.import_module(PY_CLASSES[owner]), owner)
        assert callable(getattr(cls, method, None)), f"{action}: no {owner}.{method}"


def _server_cli_help(argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    """What the server's `loom <argv> --help` prints, for a command its parser holds: the
    operator commands, such as `loom settings`, that the SDK's `loom` does not have."""
    from server.cli import app

    parser = argparse.ArgumentParser(prog="loom")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for add in app._SUBCOMMAND_BUILDERS:
        add(sub)
    capsys.readouterr()
    with pytest.raises(SystemExit) as exit_:
        parser.parse_args([*argv, "--help"])
    assert exit_.value.code == 0, f"loom {' '.join(argv)} is not a server command"
    return capsys.readouterr().out


def _admin_pages() -> dict[str, str]:
    """Each admin page of the dashboard by its path (`admin:settings` is at
    `/admin/settings`), with its sidebar label."""
    found = re.findall(r'\{ id: "(admin:\w+)", label: "([^"]+)"', _SIDEBAR.read_text())
    return {"/" + view.replace(":", "/"): label for view, label in found}


def test_each_page_lists_its_actions_and_no_cell_is_empty() -> None:
    for page, actions in ACTIONS.items():
        rows = _rows(page)
        assert [row["Action"] for row in rows] == actions, page
        for row in rows:
            for column, cell in row.items():
                assert re.search(r"[A-Za-z]{3}", cell), f"{row['Action']}: nothing under {column}"


def test_op_cells_name_operations_that_exist() -> None:
    """A cell names operations, or the admin route a row's action takes first."""
    from scripts.codegen.sdk_py_admin_gen import admin_routes

    routes = {route.path for route in admin_routes()}
    for page in ACTIONS:
        for row in _rows(page):
            cell = row["Op and fields"]
            if cell.startswith("None"):
                continue
            if route := _route(row):
                assert route in routes, f"{row['Action']}: {route} is not an admin route"
                continue
            ops = ops_in(cell)
            assert ops, f"{row['Action']}: the op cell names no operation"
            for op in ops:
                assert op in OPERATIONS_BY_NAME, f"{row['Action']}: {op} is not an operation"


def test_mcp_cells_match_the_rosters() -> None:
    """A cell names the op's tool on toolsets that list it, and on every curated toolset
    that does; `loom_op` for an op MCP serves; None for an op MCP hides."""
    for _, row, op in _op_rows():
        cell, action = row["MCP"], row["Action"]
        hidden = op in _MCP_HIDDEN_OPS
        assert cell.startswith("None") == hidden, f"{action}: MCP cell for {op}"
        if hidden:
            continue
        listed = set(op_toolsets(op))
        rostered = re.findall(r"`(loom_\w+)` on the `(\w+)` toolset", cell)
        for tool, toolset in rostered:
            assert tool == OPERATIONS_BY_NAME[op].mcp_tool_name, f"{action}: {tool}"
            assert toolset in listed, f"{action}: {op} is not on {toolset}"
        named = {toolset for _, toolset in rostered}
        assert (listed & CURATED_TOOLSETS) <= named, f"{action}: {sorted(listed)}"
        assert re.findall(r'`loom_op` with `op="([^"]+)"`', cell) == [op], action


def test_sdk_cells_name_methods_that_exist() -> None:
    for _, row, op in _op_rows():
        action, py, ts = row["Action"], row["Python SDK"], row["TypeScript SDK"]
        if not py.startswith("None"):
            _assert_python_methods(action, py)
        if not ts.startswith("None"):
            calls = re.findall(r"`client\.(\w+)\.(\w+)\(\.\.\.\)`", ts)
            assert calls, f"{action}: the TypeScript cell names no method"
            assert (op.split(".", 1)[0], ts_methods()[op]) in calls, f"{action}: {calls}"


def _assert_commands(
    action: str, cell: str, help_of: Callable[[list[str]], str], op: str = ""
) -> None:
    """Each `loom ...` line of a CLI cell is a command whose help, from `help_of`, prints
    every flag the line passes; `loom call` calls the row's operation."""
    lines = [span for span in code_spans(cell) if span.startswith("loom ")]
    assert lines, f"{action}: the CLI cell names no command"
    for line in lines:
        for path, flags in cli_commands(line):
            if path[0] == "call":
                assert path == ["call", op], f"{action}: `{line}` calls another operation"
                path = ["call"]
            printed = help_of(path)
            for flag in flags:
                assert re.search(rf"(?<![\w-]){flag}(?![\w-])", printed), f"`{line}`: {flag}"


def test_cli_cells_name_commands_and_flags_that_exist(capsys: pytest.CaptureFixture[str]) -> None:
    for _, row, op in _op_rows():
        if not row["CLI"].startswith("None"):
            _assert_commands(row["Action"], row["CLI"], lambda path: cli_help(path, capsys), op)


def test_dashboard_cells_match_the_reach_manifest() -> None:
    for _, row, op in _op_rows():
        none = row["Dashboard"].startswith("None")
        assert none == (op in NOT_IN_DASHBOARD), f"{row['Action']}: dashboard cell for {op}"
        if not none:
            assert "dashboard" in STATIC_REACH[op], f"{row['Action']}: {op} has no control"


def test_admin_route_rows_name_surfaces_that_exist(capsys: pytest.CaptureFixture[str]) -> None:
    """A row whose action takes an admin route: the settings a `settings.set` row names
    are live; neither MCP nor the TypeScript SDK sends the route; the Python cell names
    methods of a documented class; the CLI cell names commands and flags of the server's
    own CLI; and the Dashboard cell names an admin page by its sidebar label and path, on
    a dashboard whose client sends the route."""
    pages = _admin_pages()
    ts_sources = "".join(p.read_text() for p in (ROOT / "sdk" / "typescript" / "src").rglob("*.ts"))
    rows = _route_rows()
    assert rows, "no row takes an admin route"
    for row, route in rows:
        action = row["Action"]
        if route == "/v1/admin/settings.set":
            for name in code_spans(row["Op and fields"])[1:]:
                field = Settings.model_fields.get(name)
                assert field is not None and is_live(field), f"{action}: {name} is not live"
        assert row["MCP"].startswith("None"), f"{action}: MCP serves no admin route"
        assert row["TypeScript SDK"].startswith("None") and route not in ts_sources, action
        if not row["Python SDK"].startswith("None"):
            _assert_python_methods(action, row["Python SDK"])
        if not row["CLI"].startswith("None"):
            _assert_commands(action, row["CLI"], lambda path: _server_cli_help(path, capsys))
        dashboard = row["Dashboard"]
        if not dashboard.startswith("None"):
            named = [span for span in code_spans(dashboard) if span in pages]
            assert named, f"{action}: the Dashboard cell names no admin page"
            for path in named:
                assert pages[path] in dashboard, f"{action}: {path} is {pages[path]!r}"
            assert f'"{route}"' in _ADMIN_API.read_text(), (
                f"{action}: the dashboard sends no {route}"
            )


def test_before_you_start_rows() -> None:
    for page, first_cells in BEFORE_ROWS.items():
        rows = table(PAGES[page], BEFORE[page], BEFORE_COLUMNS)
        assert [row["Capability"] for row in rows] == first_cells, page


def test_settings_the_pages_name_exist() -> None:
    # A client variable such as LOOM_RUN_ID is documented as a non-setting name, and a
    # coding plugin's (LOOM_RUN_LEDGER) in the first cell of a row of its hooks reference.
    plugin = {
        name
        for line in _HOOKS.read_text().splitlines()
        if line.startswith("| `LOOM_")
        for name in re.findall(r"`(LOOM_[A-Z_]+)`", line.split("|")[1])
    }
    known = {f"LOOM_{name.upper()}" for name in Settings.model_fields} | NON_SETTINGS_ENV | plugin
    for page in [*PAGES.values(), _ARCHITECTURE, USE_CASE]:
        named = set(re.findall(r"LOOM_(?:RUN|QUESTION)_[A-Z_]+", page.read_text()))
        assert named <= known, f"{page.name}: {sorted(named - known)}"


def test_client_coverage() -> None:
    """The runs page holds the client coverage; every other page links to it."""
    assert section(PAGES["runs"], "### Client coverage").strip()
    for page, path in PAGES.items():
        if page != "runs":
            assert "runs.md#client-coverage" in path.read_text(), page


def test_the_sections_the_pages_link_to_exist() -> None:
    for heading in (
        "## Live state",
        "### How a call names its run",
        "### States",
        "### Client coverage",
        "### Runs of a pull request",
        "## Intents and overlaps",
        "### Overlaps you cannot see in full",
        "## Who sees a run",
    ):
        assert section(PAGES["runs"], heading).strip(), heading


def _surface_literals() -> str:
    """Every non-test source of the surfaces, joined, with Python's implicit string
    joins undone so a sentence split over lines reads as one literal."""
    texts = []
    for root in _SURFACE_SOURCES:
        for path in root.rglob("*"):
            if path.suffix not in {".py", ".ts", ".tsx", ".mjs"} or ".test." in path.name:
                continue
            if "tests" in path.parts or "node_modules" in path.parts:
                continue
            texts.append(path.read_text(encoding="utf-8"))
    return re.sub(r'"\s*\n\s*"', "", "\n".join(texts))


def test_quoted_sentences_are_printed_by_a_surface() -> None:
    printed = _surface_literals()
    for page in [*PAGES.values(), USE_CASE]:
        text = " ".join(page.read_text(encoding="utf-8").split())
        for sentence in SURFACE_SENTENCES:
            if sentence in text:
                assert sentence in printed, f"{page.name}: no surface prints {sentence!r}"


def test_the_runs_page_names_both_presence_switches() -> None:
    """Who sees a run names the deployment's scope with its values, and the run's own
    choice with the plugin's option and variable that turn it off."""
    text = section(PAGES["runs"], "## Who sees a run")
    for word in (
        "LOOM_RUN_PRESENCE_SCOPE",
        "`maintainers`",
        "`readers`",
        "`off`",
        "`presence: on`",
    ):
        assert word in text, word
    assert re.search(r"`run_presence\b", text) and re.search(r"`LOOM_RUN_PRESENCE=", text)


def test_the_use_case_page_links_each_table_and_copies_none() -> None:
    """The use-case page links each feature page's section that lists its surfaces and
    holds no table of actions of its own."""
    text = USE_CASE.read_text()
    for target in (
        "../features/runs.md#every-action-on-every-surface",
        "../features/code-index/history-and-prs.md#every-action-on-every-surface",
        "../features/tasks-and-decisions.md#questions",
        "../features/runs.md#client-coverage",
    ):
        assert f"]({target})" in text, target
    assert not [line for line in text.splitlines() if line.startswith("| Action")]


def test_the_use_case_page_holds_the_loop_example_whole() -> None:
    """The page's python block is the example file, byte for byte, so the loop the page
    shows is the one the smoke test runs."""
    blocks = re.findall(r"^```python\n(.*?)^```$", USE_CASE.read_text(), re.DOTALL | re.MULTILINE)
    assert blocks == [_LOOP_EXAMPLE.read_text()]
