"""The Codex plugin is the Claude Code plugin with different
wiring. The copies are current, the wiring names only scripts and events that
exist, both manifests agree, the marketplace points at the plugin, and
`loom install --client codex` registers through `codex mcp add`."""

from __future__ import annotations

import io
import json
import re
import shutil
import subprocess
import sys
import tomllib
from contextlib import redirect_stdout
from pathlib import Path

import pytest

import server
from server.cli._client import DEFAULT_BASE_URL
from server.identity.app.token_clients import codex_tool_limits

ROOT = Path(__file__).resolve().parents[2]
CLAUDE = ROOT / "integrations" / "claude-code-plugin"
CODEX = ROOT / "integrations" / "codex-plugin"

# Codex hook events (learn.chatgpt.com/docs/hooks, 2026-09).
CODEX_EVENTS = {
    "SessionStart",
    "SessionEnd",
    "SubagentStart",
    "SubagentStop",
    "PreToolUse",
    "PermissionRequest",
    "PostToolUse",
    "PreCompact",
    "PostCompact",
    "UserPromptSubmit",
    "Stop",
    "Interrupt",
}


def _hooks(path: Path) -> dict:
    return json.loads(path.read_text())["hooks"]


def _commands(hooks: dict) -> list[tuple[str, str]]:
    out = []
    for event, groups in hooks.items():
        for g in groups:
            for h in g["hooks"]:
                out.append((event, h["command"]))
    return out


def test_codex_copies_are_current() -> None:
    r = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "codegen" / "agent_plugin_sync.py"), "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r.returncode == 0, r.stderr


def test_codex_wiring_names_codex_events_and_existing_scripts() -> None:
    hooks = _hooks(CODEX / "hooks" / "hooks.json")
    assert set(hooks) <= CODEX_EVENTS, set(hooks) - CODEX_EVENTS
    for event, cmd in _commands(hooks):
        m = re.fullmatch(
            r'sh "\$\{PLUGIN_ROOT\}/bin/loom-node" "\$\{PLUGIN_ROOT\}/hooks/([a-z-]+\.mjs)" (\w+) codex',
            cmd,
        )
        assert m, f"{event}: unexpected command shape: {cmd}"
        script, argv_event = m.group(1), m.group(2)
        assert (CODEX / "hooks" / script).is_file(), f"{event}: {script} missing"
        assert argv_event == event, f"{event}: script told {argv_event}"


def test_codex_wiring_matches_on_codex_tool_names() -> None:
    hooks = _hooks(CODEX / "hooks" / "hooks.json")
    pre = [g.get("matcher", "") for g in hooks["PreToolUse"]]
    post = [g.get("matcher", "") for g in hooks["PostToolUse"]]
    # the shunt watches the shell tool (Codex has no Read/Grep), the edit
    # hooks watch apply_patch
    assert any("Bash" in m and "shell" in m for m in pre)
    assert any("apply_patch" in m for m in pre)
    assert any("apply_patch" in m for m in post)
    assert not any(m in {"Read", "Grep", "Read|Grep|Bash"} for m in pre)


def test_codex_session_end_runs_only_fire_and_forget_scripts() -> None:
    """Codex gives SessionEnd hooks one second; the conversation hook (which
    waits for a settle and reads a file) does its work at Stop."""
    hooks = _hooks(CODEX / "hooks" / "hooks.json")
    end = {
        re.search(r"hooks/([a-z-]+)\.mjs", c).group(1)
        for _, c in _commands({"SessionEnd": hooks["SessionEnd"]})
    }
    assert "loom-conversation" not in end
    assert "loom-usage" not in {
        re.search(r"hooks/([a-z-]+)\.mjs", c).group(1) for _, c in _commands(hooks)
    }
    assert {"loom-capture", "loom-run", "loom-session-memory"} <= end


def test_codex_hands_session_memory_off_before_a_compaction_and_at_stop() -> None:
    """Session memory is handed off in windows, and Codex starts each script as a
    hook of its own: wired at SessionEnd alone, a session that is never ended
    has none of its turns extracted."""
    hooks = _hooks(CODEX / "hooks" / "hooks.json")
    for event in ("PreCompact", "Stop", "SessionEnd"):
        scripts = {
            re.search(r"hooks/([a-z-]+)\.mjs", c).group(1)
            for _, c in _commands({event: hooks[event]})
        }
        assert "loom-session-memory" in scripts, event


def test_codex_reports_the_run_s_turn_and_wait_from_loom_run() -> None:
    """Codex has no launcher: loom-run reports a turn's end at Stop, and a permission
    prompt or an interrupted turn as the one hook of its event."""
    hooks = _hooks(CODEX / "hooks" / "hooks.json")

    def scripts(event: str) -> list[str]:
        return [
            re.search(r"hooks/([a-z-]+)\.mjs", c).group(1)
            for _, c in _commands({event: hooks[event]})
        ]

    assert "loom-run" in scripts("Stop")
    assert scripts("PermissionRequest") == ["loom-run"]
    assert scripts("Interrupt") == ["loom-run"]


def test_every_claude_hook_script_is_wired_or_named_as_left_out() -> None:
    """A script the Claude Code plugin runs is either wired for Codex or the
    Codex hooks.json says why it is not (loom-usage)."""
    # the detached flushers are started by hooks, never by the host
    flushers = {"loom-flush", "loom-code-events-flush"}
    claude_scripts = {p.stem for p in (CLAUDE / "hooks").glob("loom-*.mjs")} - flushers
    codex_hooks = (CODEX / "hooks" / "hooks.json").read_text()
    wired = set(re.findall(r"hooks/(loom-[a-z-]+)\.mjs\" \w+ codex", codex_hooks))
    left_out = claude_scripts - wired
    for name in left_out:
        assert name in codex_hooks, (
            f"{name} is neither wired for Codex nor explained in its hooks.json"
        )


def test_manifests_agree_and_marketplace_points_at_the_plugin() -> None:
    codex = json.loads((CODEX / ".codex-plugin" / "plugin.json").read_text())
    claude = json.loads((CLAUDE / ".claude-plugin" / "plugin.json").read_text())
    assert claude["name"] == "clickhouse-loom"
    assert codex["name"] == "loom"
    assert codex["version"] == claude["version"], "one plugin version, stated twice"
    assert codex["skills"] == "./skills/"
    assert {p.name for p in (CODEX / "skills").iterdir()} == {
        p.name for p in (CLAUDE / "skills").iterdir()
    }
    mp = json.loads((ROOT / ".agents" / "plugins" / "marketplace.json").read_text())
    entry = next(p for p in mp["plugins"] if p["name"] == "loom")
    assert entry["source"] == {"source": "local", "path": "./integrations/codex-plugin"}
    assert (ROOT / entry["source"]["path"] / ".codex-plugin" / "plugin.json").is_file()


def test_claude_hooks_json_still_passes_no_client_argument() -> None:
    """Claude Code stays the default client: its wiring passes no client
    argument, so the scripts fall back to `claude-code`."""
    for groups in _hooks(CLAUDE / "hooks" / "hooks.json").values():
        for g in groups:
            for h in g["hooks"]:
                assert h["command"] == "node", h
                assert len(h["args"]) == 2, h
                assert re.fullmatch(r"\$\{CLAUDE_PLUGIN_ROOT\}/hooks/[a-z-]+\.mjs", h["args"][0]), h


# ---- loom install --client codex -------------------------------------------


def test_install_codex_registers_through_codex_mcp_add(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.cli.install as cli
    from server.cli._install_common import INSTALL_CLIENTS

    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert INSTALL_CLIENTS["codex"]["linux"].endswith("config.toml")
    buf = io.StringIO()
    with redirect_stdout(buf):
        assert cli._install_one(
            "codex", token="T.T.T", server_url="https://h/", name="loom", dry_run=True
        )
    out = buf.getvalue()
    assert (
        'codex mcp add loom "https://h/mcp?toolset=coding"' not in out
    )  # url is a flag, not positional
    assert (
        'codex mcp add loom --url "https://h/mcp?toolset=coding" --bearer-token-env-var LOOM_API_KEY'
        in out
    )
    assert "[mcp_servers.loom]" in out and 'bearer_token_env_var = "LOOM_API_KEY"' in out
    assert 'export LOOM_API_KEY="<token>"' in out
    assert "T.T.T" not in out
    # the token never lands in the TOML Codex keeps
    toml = out.split("[mcp_servers.loom]", 1)[1].split("Codex reads", 1)[0]
    assert "T.T.T" not in toml


def test_install_codex_dry_run_runs_nothing_and_capture_writes_loom_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.cli.install as cli

    monkeypatch.setenv("HOME", str(tmp_path))
    cfg = tmp_path / ".loom" / "config.json"
    cfg.parent.mkdir()
    cfg.write_text(json.dumps({"namespace": "keep-me"}))
    buf = io.StringIO()
    with redirect_stdout(buf):
        assert cli._install_codex_capture(
            "https://h/", "CAP", dry_run=False, record_sessions=cli.RecordSessions(None, ["codex"])
        )
    d = json.loads(cfg.read_text())
    assert d == {"namespace": "keep-me", "url": "https://h", "token": "CAP"}
    assert oct(cfg.stat().st_mode & 0o777) == "0o600"
    out = buf.getvalue()
    assert (
        "codex plugin marketplace add ClickHouse/loom" in out
        and "codex plugin add loom@loom" in out
    )


def test_the_token_mint_client_table_names_codex() -> None:
    from server.identity.app.token_clients import MCP_CLIENTS

    assert "codex" in MCP_CLIENTS
    # the dashboard's picker mirrors this list
    ts = (ROOT / "frontend" / "src" / "lib" / "clients.ts").read_text()
    for cid in MCP_CLIENTS:
        assert f'"{cid}"' in ts, f"frontend client list lacks {cid}"


def test_codex_plugin_bundles_its_mcp_entry() -> None:
    """The Codex plugin carries its own MCP entry, so install
    is `codex plugin add` alone — no `codex mcp add`, no LOOM_API_KEY."""
    manifest = json.loads((CODEX / ".codex-plugin" / "plugin.json").read_text())
    assert manifest["mcpServers"] == "./.mcp.json"
    servers = json.loads((CODEX / ".mcp.json").read_text())["mcpServers"]
    assert set(servers) == {"loom"}
    entry = servers["loom"]
    assert entry["type"] == "http"
    defaults = json.loads((CODEX / "plugin-defaults.json").read_text())
    assert entry["url"] == f"{defaults['server_url']}/mcp?toolset=coding"
    # `loom doctor --client` judges the plugin add by this URL, and install.sh
    # prints it as the one the plugin always uses.
    assert defaults["server_url"] == DEFAULT_BASE_URL
    installer = (ROOT / "install.sh").read_text()
    default = re.search(r"^\s*default_url=(\S+)$", installer, re.M)
    assert default and default[1] == DEFAULT_BASE_URL
    # Codex runs the helper through `sh -c` on Unix and `cmd.exe /C` on
    # Windows, in the session's cwd with a cleared environment (no
    # PLUGIN_ROOT/CODEX_HOME). `node -e`, which both run, loads the newest
    # installed helper under the home directory; under sh, the newest
    # launcher under $HOME is the fallback when that step fails (no node
    # on PATH, one older than 18, or no installed copy).
    helper = entry["http_headers_helper"]
    assert helper.startswith('node -e "')
    assert "'.codex','plugins','cache','loom','loom'" in helper
    assert '"$HOME"/.codex/plugins/cache/loom/loom/*/bin/loom-node' in helper
    assert '"${l%/*}/loom-mcp-headers.mjs"' in helper
    assert "sort -V | tail -1" in helper
    assert "bearer_token_env_var" not in entry  # the token comes from ~/.loom/config.json
    assert (CODEX / "bin" / "loom-mcp-headers.mjs").is_file()
    assert (CODEX / "bin" / "loom-node").is_file()


def test_codex_plugin_entry_gives_large_replies_their_token_limit() -> None:
    """The plugin's entry gives each large-reply tool the output token limit a
    `loom install` entry gives it, so a whole reply reaches the model."""
    entry = json.loads((CODEX / ".mcp.json").read_text())["mcpServers"]["loom"]
    assert entry["tools"] == codex_tool_limits()


def test_codex_page_override_carries_the_shipped_helper_and_tool_limits() -> None:
    """The config.toml override on the Codex page replaces the plugin's entry
    whole, so its helper and tool limits must be the ones the plugin ships."""
    page = (ROOT / "docs" / "features" / "integrations" / "codex.md").read_text()
    block = re.search(r"```toml\n(\[mcp_servers\.loom\]\n.*?)```", page, re.S)
    assert block, "codex.md has no [mcp_servers.loom] override"
    override = tomllib.loads(block.group(1))["mcp_servers"]["loom"]
    entry = json.loads((CODEX / ".mcp.json").read_text())["mcpServers"]["loom"]
    assert override["http_headers_helper"] == entry["http_headers_helper"]
    assert override["tools"] == entry["tools"]


def test_the_mcp_clients_page_appends_the_tables_the_install_appends() -> None:
    page = (ROOT / "docs" / "features" / "integrations" / "mcp-clients.md").read_text()
    block = re.search(r"```toml\n(\[mcp_servers\.loom\.tools\..*?)```", page, re.S)
    assert block, "mcp-clients.md has no tools tables for Codex"
    assert tomllib.loads(block.group(1)) == {
        "mcp_servers": {"loom": {"tools": codex_tool_limits()}}
    }


def test_both_plugins_ship_one_version() -> None:
    codex = json.loads((CODEX / ".codex-plugin" / "plugin.json").read_text())["version"]
    claude = json.loads(
        (
            ROOT / "integrations" / "claude-code-plugin" / ".claude-plugin" / "plugin.json"
        ).read_text()
    )["version"]
    assert codex == claude


def test_the_minimum_server_version_is_no_newer_than_the_server() -> None:
    """lib/server-version.mjs names one X.Y.Z minimum, synced into both plugins, no
    newer than the server (when it rises: .claude/rules/plugins.md)."""
    source = (CLAUDE / "lib" / "server-version.mjs").read_text()
    match = re.search(r'^export const MIN_SERVER_VERSION = "(\d+\.\d+\.\d+)";$', source, re.M)
    assert match, "MIN_SERVER_VERSION is not a plain X.Y.Z literal"
    minimum = match.group(1)
    current = tuple(int(p) for p in server.__version__.split("-")[0].split("."))
    assert tuple(int(p) for p in minimum.split(".")) <= current


def test_plugins_carry_nothing_the_plugin_directory_warns_about() -> None:
    """The plugin directory's validator warns on a skill's `allowed-tools`, on a
    manifest field Claude Code does not know and on a tool matcher for a server
    the plugin does not ship (`claude plugin validate --profile directory
    --strict`)."""
    for plugin in (CLAUDE, CODEX):
        for skill in (plugin / "skills").glob("*/SKILL.md"):
            frontmatter = skill.read_text().split("\n---", 1)[0]
            assert "allowed-tools:" not in frontmatter, skill
    claude = json.loads((CLAUDE / ".claude-plugin" / "plugin.json").read_text())
    assert "minServerVersion" not in claude
    # A plugin's own server's tools are mcp__plugin_<plugin>_<server>__<tool>. The
    # launcher holds the matcher of each script it runs after a tool call.
    matchers = [
        g.get("matcher", "") for g in _hooks(CLAUDE / "hooks" / "hooks.json")["PostToolUse"]
    ]
    matchers += re.findall(r'tools: "([^"]+)"', (CLAUDE / "hooks" / "loom-record.mjs").read_text())
    assert "mcp__plugin_clickhouse-loom_loom__.*" in matchers
    assert not any("mcp__loom__" in m for m in matchers), matchers


def test_listing_icons_are_files_the_plugins_ship() -> None:
    """The directory listings read these paths; one that does not exist ships a listing
    with no icon."""
    claude = json.loads((CLAUDE / ".claude-plugin" / "plugin.json").read_text())
    skill = json.loads((ROOT / ".claude-plugin" / "plugin.json").read_text())
    interface = json.loads((CODEX / ".codex-plugin" / "plugin.json").read_text())["interface"]
    assert (CLAUDE / claude["icon"]).is_file()
    assert (ROOT / skill["icon"]).is_file()
    assert (CODEX / interface["logo"]).is_file()
    assert (CODEX / interface["composerIcon"]).is_file()


def test_codex_default_prompts_fit_the_directory() -> None:
    """Codex shows at most three default prompts of at most 128 characters each."""
    prompts = json.loads((CODEX / ".codex-plugin" / "plugin.json").read_text())["interface"][
        "defaultPrompt"
    ]
    assert isinstance(prompts, list)
    assert 1 <= len(prompts) <= 3
    assert all(len(p) <= 128 for p in prompts)


def test_skills_find_the_codex_plugin_root_under_the_loom_marketplace() -> None:
    """A glob over every marketplace sorts by marketplace name first, so
    `cache/zz-old/loom/0.8.0/` would beat `cache/loom/loom/0.9.30/`; the skills
    read versions of this marketplace's copy only, as `.mcp.json` does."""
    globs = [
        (path.relative_to(ROOT), glob)
        for path in sorted((CLAUDE / "skills").rglob("SKILL.md"))
        for glob in re.findall(r"\.codex/plugins/cache/\S*", path.read_text())
    ]
    assert globs, "no skill locates the plugin under Codex"
    for path, glob in globs:
        assert glob.startswith(".codex/plugins/cache/loom/loom/*/"), f"{path}: {glob}"


def test_loom_switch_skill_is_user_only() -> None:
    """No model invokes the switch skill on its own, under either host: Claude
    Code reads `disable-model-invocation`, Codex reads `agents/openai.yaml`.
    A switch is the person's, never the agent's."""
    for root in (CLAUDE, CODEX):
        skill = root / "skills" / "loom-switch"
        text = (skill / "SKILL.md").read_text()
        front = text.split("\n---\n", 1)[0]
        assert re.search(r"^disable-model-invocation: true$", front, re.MULTILINE), root.name
        assert (skill / "agents" / "openai.yaml").read_text() == (
            "policy:\n  allow_implicit_invocation: false\n"
        ), root.name
