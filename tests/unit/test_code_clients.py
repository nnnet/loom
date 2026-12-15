"""The coding-agent client registry (`server/code/domain/clients.py`): the ids a code call
is attributed to, the six clients with a code hook, and the docs table built from them."""

from __future__ import annotations

import dataclasses
import re
from pathlib import Path

from server.code.domain import clients
from server.observability import invocation


def test_the_client_ids_are_fixed_in_order():
    assert clients.CLIENT_IDS == (
        "claude-code",
        "codex",
        "cursor",
        "copilot",
        "gemini",
        "opencode",
        "mcp",
        "sdk",
        "dashboard",
        "unknown",
    )
    assert len(set(clients.CLIENT_IDS)) == len(clients.CLIENT_IDS)
    assert all(re.fullmatch(clients.ID_RE, c) for c in clients.CLIENT_IDS)
    assert tuple(clients.CLIENT_LABELS) == clients.CLIENT_IDS
    assert set(clients.REPORT_CLIENTS) == set(clients.CLIENT_IDS) - {"dashboard"}


def test_the_hook_clients_are_the_first_six_ids():
    assert tuple(clients.HOOK_CLIENTS) == clients.CLIENT_IDS[:6]
    for cid, client in clients.HOOK_CLIENTS.items():
        assert client.id == cid
        assert client.label == clients.CLIENT_LABELS[cid]
        assert client.judged_tools, cid
        assert client.mcp_attributed in {"session", "client", "header", "none"}
    assert not clients.HOOK_CLIENTS["claude-code"].experimental
    assert not clients.HOOK_CLIENTS["codex"].experimental
    assert all(clients.HOOK_CLIENTS[c].experimental for c in clients.CLIENT_IDS[2:6])


def test_only_the_verified_clients_claim_a_refusal_reaches_the_model():
    verified = {c.id for c in clients.HOOK_CLIENTS.values() if c.refusal_verified}
    assert verified == {"claude-code", "codex", "gemini", "opencode"}
    followed = {c.id for c in clients.HOOK_CLIENTS.values() if c.tool_follow_verified}
    assert followed == {"claude-code", "codex", "gemini", "opencode"}


def test_the_checked_versions():
    assert {c.id: c.checked_versions for c in clients.HOOK_CLIENTS.values()} == {
        "claude-code": (),
        "codex": ("0.177.3",),
        "cursor": ("3.34.14", "3.34.23"),
        "copilot": ("1.0.125",),
        "gemini": ("0.73.0",),
        "opencode": ("2.5.1",),
    }


def test_the_id_rule_is_the_declared_value_rule():
    assert clients.ID_RE == "^" + invocation._ID.pattern + "$"


def test_the_plugin_clients_get_their_hook_from_the_plugin():
    assert clients.PLUGIN_HOOK_CLIENTS == {"claude-code", "codex"}
    assert "Loom plugin" in clients.HOOK_CLIENTS["codex"].install_hint
    assert clients.HOOK_CLIENTS["gemini"].install_hint == "loom install --client gemini"
    assert clients.HOOK_CLIENTS["cursor"].install_hint == "loom install --client cursor"
    # `loom install` writes no code hook for a client whose allow output waits.
    waiting = dataclasses.replace(clients.HOOK_CLIENTS["cursor"], allow_verified=False)
    assert waiting.install_hint == clients.ALLOW_UNVERIFIED


def _unverified_allow_clients(source: str) -> set[str]:
    """The clients whose allow literal in lib/allow-output.mjs follows a comment that
    says it is unverified: an exported constant's comment covers every ALLOW_BY_CLIENT
    key set to that constant, a key's own comment that key."""
    found: set[str] = set()
    for comment, line in re.findall(r"((?:^ *//.*\n)+)(.*)", source, re.M):
        if "Unverified" not in comment:
            continue
        constant = re.match(r"export const (\w+) =", line)
        if constant:
            found |= set(re.findall(rf'^ *"?([\w-]+)"?: {constant[1]},', source, re.M))
        elif key := re.match(r' *"?([\w-]+)"?:', line):
            found.add(key[1])
    return found


def test_loom_install_installs_the_hook_of_the_clients_without_a_plugin():
    assert clients.HOOK_INSTALL_CLIENTS == ("cursor", "copilot", "gemini", "opencode")
    # `loom install` writes no code hook entry for a client whose allow literal waits on a
    # recorded session.
    root = Path(__file__).resolve().parents[2]
    allow = (root / "integrations/claude-code-plugin/lib/allow-output.mjs").read_text()
    waiting = {c.id for c in clients.HOOK_CLIENTS.values() if not c.allow_verified}
    assert waiting == _unverified_allow_clients(allow)
    assert _unverified_allow_clients(
        '// Unverified.\nexport const A_ALLOW = "{}";\nconst X = {\n  a: A_ALLOW,\n'
        '  // Unverified too.\n  "b-c": "{}",\n  d: "",\n};\n'
    ) == {"a", "b-c"}


def test_the_client_table_has_one_aligned_row_per_hook_client():
    text = clients.render_client_table(clients.HOOK_CLIENTS)
    rows = text.splitlines()
    assert len(rows) == 2 + len(clients.HOOK_CLIENTS)
    assert rows[0].startswith("| Client ") and "| Versions checked |" in rows[0]
    assert re.fullmatch(r"\|( -+ \|)+", rows[1])
    assert len({len(row) for row in rows}) == 1, "every row is padded to the same width"
    cells = [[c.strip() for c in row.strip("|").split("|")] for row in rows[2:]]
    assert [c[0] for c in cells] == [c.label for c in clients.HOOK_CLIENTS.values()]
    by_label = {c[0]: c for c in cells}
    assert by_label["Claude Code"] == [
        "Claude Code",
        "yes",
        "`Read`, `Grep`, `Bash`",
        "—",
        "client and session",
        "—",
    ]
    assert by_label["Cursor (Grok Build)"][1:4] == ["experimental", "`Shell`, `Grep`", "`Read`"]
    # Copilot CLI's view, grep and rg arguments are undocumented: those calls are only observed.
    assert by_label["GitHub Copilot CLI"][2:4] == ["`bash`", "`view`, `grep`, `rg`"]
    assert by_label["Codex"][5] == "0.177.3"
    # Only the plugin's MCP entries send X-Loom-Client; another client's entry may not.
    assert by_label["Codex"][4] == "client; session not attributed"
    for label in ("Cursor (Grok Build)", "GitHub Copilot CLI"):
        assert by_label[label][4] == (
            "client if the MCP entry sends `X-Loom-Client`; session not attributed"
        )
    assert text == clients.render_client_table(clients.HOOK_CLIENTS), "the render is deterministic"
    only = clients.render_client_table({"codex"}).splitlines()
    assert len(only) == 3 and only[2].startswith("| Codex "), "only the clients named"


def test_the_docs_hold_the_rendered_client_table():
    """The page lists the clients whose hook ships: those with a plugin adapter."""
    root = Path(__file__).resolve().parents[2]
    adapters = root / "integrations" / "claude-code-plugin" / "lib" / "adapters"
    shipped = {p.stem for p in adapters.glob("*.mjs")}
    assert shipped and shipped <= set(clients.HOOK_CLIENTS), shipped
    page = (root / "docs" / "features" / "code-index" / "agent-use.md").read_text()
    between = page.split("<!-- client-table:start -->", 1)[1].split("<!-- client-table:end -->")[0]
    rendered = clients.render_client_table(shipped)
    assert between.strip() == rendered, f"paste between the client-table markers:\n{rendered}"
