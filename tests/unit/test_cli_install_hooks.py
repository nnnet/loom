"""`loom install` and `loom install --remove` for the code hook of Cursor (Grok Build),
GitHub Copilot CLI, Gemini CLI and OpenCode (`server.cli.install_hooks`), in a temporary
home with a fake `node` on PATH."""

from __future__ import annotations

import argparse
import base64
import dataclasses
import json
import shutil
import sys
from pathlib import Path

import pytest

import server.cli._install_common as common
import server.cli.install as cli
import server.cli.install_hooks as hooks
from server.cli.jsonc_edit import JsoncEditError, remove_nested_key, upsert_nested_key
from server.code.domain.clients import ALLOW_UNVERIFIED, HOOK_CLIENTS

REAL_NODE = shutil.which("node")
VERSION = hooks.bundle_version()
CURSOR_SHELL = (
    Path(__file__).resolve().parents[2]
    / "integrations/claude-code-plugin/tests/fixtures/hook-payloads/cursor/shell.json"
)

# Answers `--version`, the self-test's read of the bundle's Cursor allow literal, and the
# self-test's hook run, from the environment; the hook run's stdin goes to $FAKE_HOOK_STDIN.
FAKE_NODE = """#!/usr/bin/env bash
case "$1" in
  --version) echo "${FAKE_NODE_VERSION:-v20.0.0}" ;;
  --input-type=module) printf '%s' "${FAKE_ALLOW-{\\}}" ;;
  *) cat >"${FAKE_HOOK_STDIN:-/dev/null}"; printf '%s\\n' "${FAKE_HOOK-{\\}}" ;;
esac
"""


def _token(namespaces: list[str]) -> str:
    claims = base64.urlsafe_b64encode(json.dumps({"namespaces": namespaces}).encode())
    return "e30." + claims.decode().rstrip("=") + ".sig"


TOKEN = _token(["team-a"])


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))
    for name in (
        "XDG_CONFIG_HOME",
        "OPENCODE_CONFIG_DIR",
        "COPILOT_HOME",
        "CLAUDE_CONFIG_DIR",
        "LOOM_API_KEY",
        "LOOM_CLIENT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(sys, "platform", "linux")
    node = tmp_path / "bin" / "node"
    node.parent.mkdir()
    node.write_text(FAKE_NODE)
    node.chmod(0o755)
    loom = tmp_path / "bin" / "loom"
    loom.write_text("#!/bin/sh\n")
    loom.chmod(0o755)
    found = {"node": str(node), "loom": str(loom)}
    monkeypatch.setattr(hooks.shutil, "which", lambda name: found.get(name))
    monkeypatch.setattr(sys.stdin, "isatty", lambda: False, raising=False)
    return home


@pytest.fixture
def cursor_unverified(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cursor standing in for a client whose allow output no recorded session confirms."""
    table = dict(HOOK_CLIENTS)
    table["cursor"] = dataclasses.replace(table["cursor"], allow_verified=False)
    monkeypatch.setattr(hooks, "HOOK_CLIENTS", table)
    monkeypatch.setattr(cli, "HOOK_CLIENTS", table)


def _install(*argv: str, token: str = TOKEN) -> int:
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    return cli._cmd_install(
        parser.parse_args([*argv, "--token", token, "--server-url", "https://loom.test"])
    )


def _remove(*clients: str) -> int:
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    return cli._cmd_install(parser.parse_args(["--remove", "--client", *clients]))


def _bundle(home: Path, version: str = VERSION) -> Path:
    return home / ".loom" / "code-hook" / version


def _command(home: Path, node: str, event: str, client: str) -> str:
    return f"'{node}' '{_bundle(home)}/hooks/loom-code-shunt.mjs' {event} {client}"


def _node() -> str:
    found = hooks.shutil.which("node")
    assert found
    return found


def _snapshot(home: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(home)): p.read_bytes()
        for p in sorted(home.rglob("*"))
        if p.is_file() and ".loom/code-hook" not in str(p)
    }


def _cursor_session_end(home: Path, *, capture: bool) -> list[dict[str, object]]:
    """The sessionEnd entries `loom install --client cursor` writes: the code hook's, then
    transcript capture's wrapper when `capture`."""
    hook = {"command": _command(home, _node(), "SessionEnd", "cursor"), "timeout": 5}
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    return [hook, {"command": f"'{wrapper}'", "timeout": 150}] if capture else [hook]


# ---- what install writes -------------------------------------------------------------


def test_copilot_gets_its_own_hook_file_and_an_mcp_entry_with_the_client_header(
    home: Path,
) -> None:
    assert _install("--client", "copilot") == 0
    written = json.loads((home / ".copilot" / "hooks" / "loom-code-hook.json").read_text())
    node = _node()
    assert written == {
        "version": 1,
        "hooks": {
            "preToolUse": [
                {
                    "type": "command",
                    "matcher": "bash|view|grep|rg|.*loom_code_(symbol|callers)",
                    "timeoutSec": 5,
                    "bash": _command(home, node, "PreToolUse", "copilot") + " || true",
                }
            ],
            "sessionEnd": [
                {
                    "type": "command",
                    "timeoutSec": 5,
                    "bash": _command(home, node, "SessionEnd", "copilot") + " || true",
                }
            ],
        },
    }
    mcp = json.loads((home / ".copilot" / "mcp-config.json").read_text())
    assert mcp["mcpServers"]["loom"] == {
        "type": "http",
        "url": "https://loom.test/mcp?toolset=coding",
        "headers": {"Authorization": f"Bearer {TOKEN}", "X-Loom-Client": "copilot"},
        "tools": ["*"],
    }
    assert (_bundle(home) / "hooks" / "loom-code-shunt.mjs").is_file()
    config = json.loads((home / ".loom" / "config.json").read_text())
    assert config == {"url": "https://loom.test", "token": TOKEN}
    assert (home / ".loom" / "config.json").stat().st_mode & 0o777 == 0o600
    # The bundle copy comes first, and must not leave the token's directory listable.
    assert (home / ".loom").stat().st_mode & 0o777 == 0o700


def test_copilot_follows_copilot_home(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("COPILOT_HOME", str(tmp_path / "copilot"))
    assert _install("--client", "copilot") == 0
    assert (tmp_path / "copilot" / "hooks" / "loom-code-hook.json").is_file()
    assert (tmp_path / "copilot" / "mcp-config.json").is_file()


def test_gemini_entries_merge_under_hooks_and_keep_the_users_own(home: Path) -> None:
    settings = home / ".gemini" / "settings.json"
    settings.parent.mkdir()
    mine = {"matcher": "write_file", "hooks": [{"type": "command", "command": "./lint.sh"}]}
    before = {"ui": {"theme": "Dracula"}, "hooks": {"BeforeTool": [mine], "AfterTool": [mine]}}
    settings.write_text(json.dumps(before, indent=2) + "\n")
    assert _install("--client", "gemini") == 0
    written = json.loads(settings.read_text())
    node = _node()

    def entry(event: str) -> dict[str, object]:
        return {
            "type": "command",
            "name": "loom-code-hook",
            "timeout": 5000,
            "command": _command(home, node, event, "gemini"),
        }

    assert written["ui"] == {"theme": "Dracula"}
    assert written["hooks"] == {
        "BeforeTool": [
            mine,
            {
                "matcher": "read_file|grep_search|search_file_content|run_shell_command"
                "|mcp_.*_loom_code_(symbol|callers)",
                "hooks": [entry("PreToolUse")],
            },
        ],
        "AfterTool": [mine],
        "SessionEnd": [{"hooks": [entry("SessionEnd")]}],
    }
    assert written["mcpServers"]["loom"]["headers"]["X-Loom-Client"] == "gemini"


def test_opencode_gets_a_plugin_directory_that_loads_the_bundle(home: Path) -> None:
    assert _install("--client", "opencode") == 0
    plugin = home / ".config" / "opencode" / "plugins" / "loom-code-hook" / "server.js"
    assert plugin.read_text() == (
        "// Written by `loom install --client opencode`; "
        "`loom install --remove --client opencode` deletes it.\n"
        f'export {{ default }} from "file://{_bundle(home)}/opencode/plugin.mjs";\n'
    )
    mcp = json.loads((home / ".config" / "opencode" / "opencode.json").read_text())
    assert mcp["mcp"]["servers"]["loom"]["headers"]["X-Loom-Client"] == "opencode"


def test_cursor_entries_merge_into_hooks_json_after_the_self_test(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    mine = {"command": "./hooks/audit.sh"}
    path.write_text(json.dumps({"version": 1, "hooks": {"preToolUse": [mine]}}, indent=2) + "\n")
    stdin = tmp_path / "self-test.json"
    monkeypatch.setenv("FAKE_HOOK_STDIN", str(stdin))
    assert _install("--client", "cursor", "--no-record-sessions") == 0
    # The self-test ran the installed hook on the recorded Shell payload, with no email.
    sent = json.loads(stdin.read_text())
    recorded = json.loads(CURSOR_SHELL.read_text())
    assert set(sent) == set(recorded)
    assert sent["cursor_version"] == recorded["cursor_version"]
    assert sent["cursor_version"] in HOOK_CLIENTS["cursor"].checked_versions
    assert (sent["tool_name"], sent["tool_input"]["command"]) == ("Shell", "true")
    assert sent["user_email"] is None
    mcp = json.loads((home / ".cursor" / "mcp.json").read_text())
    assert mcp["mcpServers"]["loom"]["headers"]["X-Loom-Client"] == "cursor"
    node = _node()
    assert json.loads(path.read_text()) == {
        "version": 1,
        "hooks": {
            "preToolUse": [
                mine,
                {
                    "command": _command(home, node, "PreToolUse", "cursor"),
                    "matcher": "Shell|Grep|Read|MCP:.*loom_code_(symbol|callers)",
                    "timeout": 5,
                },
            ],
            "sessionEnd": [{"command": _command(home, node, "SessionEnd", "cursor"), "timeout": 5}],
        },
    }


def test_cursor_without_a_verified_allow_output_gets_mcp_and_no_code_hook(
    home: Path, cursor_unverified: None, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor") == 0
    out = capsys.readouterr().out
    assert f"cursor: {ALLOW_UNVERIFIED}" in out
    assert not (home / ".cursor" / "hooks.json").exists()
    mcp = json.loads((home / ".cursor" / "mcp.json").read_text())
    assert mcp["mcpServers"]["loom"]["headers"]["X-Loom-Client"] == "cursor"


def test_cursor_without_a_verified_allow_output_still_gets_transcript_capture(
    home: Path, cursor_unverified: None, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    assert "✓ cursor capture: wrote url + token → " in capsys.readouterr().out
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    assert json.loads((home / ".cursor" / "hooks.json").read_text()) == {
        "version": 1,
        "hooks": {"sessionEnd": [{"command": f"'{wrapper}'", "timeout": 150}]},
    }


def test_hook_flag_on_cursor_without_a_verified_allow_output_exits_2(
    home: Path, cursor_unverified: None, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--hook") == 2
    assert f"ERROR: cursor: {ALLOW_UNVERIFIED}" in capsys.readouterr().err
    assert not (home / ".cursor").exists()


@pytest.mark.parametrize(
    "text",
    ['{"version": 1, "hooks": {"stop": [{"command": "x"}]}}\n', '// mine\n{"hooks": {}}\n'],
    ids=["json", "comments"],
)
def test_cursor_without_a_verified_allow_output_leaves_the_users_hooks_json_alone(
    home: Path, text: str, cursor_unverified: None, capsys: pytest.CaptureFixture[str]
) -> None:
    """Loom writes nothing to it, so it is neither parsed nor rewritten: its bytes, inode,
    mode and mtime stay, and comments in it fail nothing."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    path.write_text(text)
    before = path.stat()
    assert _install("--client", "cursor") == 0
    assert _remove("cursor") == 0
    after = path.stat()
    assert path.read_text() == text
    assert (after.st_ino, after.st_mode, after.st_mtime_ns) == (
        before.st_ino,
        before.st_mode,
        before.st_mtime_ns,
    )
    assert "ERROR" not in capsys.readouterr().err


# ---- reruns, upgrades and removal ----------------------------------------------------


@pytest.mark.parametrize("client", ["copilot", "gemini", "opencode", "cursor"])
def test_a_second_run_is_byte_identical_and_remove_restores_the_users_files(
    home: Path, client: str, capsys: pytest.CaptureFixture[str]
) -> None:
    user = {
        "gemini": (".gemini/settings.json", {"ui": {"theme": "x"}, "hooks": {"AfterTool": []}}),
        "cursor": (".cursor/hooks.json", {"version": 1, "hooks": {"stop": [{"command": "x"}]}}),
        "copilot": (".copilot/mcp-config.json", {"mcpServers": {"git": {"command": "uvx"}}}),
        "opencode": (".config/opencode/opencode.json", {"theme": "dark"}),
    }
    name, doc = user[client]
    (home / name).parent.mkdir(parents=True)
    (home / name).write_text(json.dumps(doc, indent=2) + "\n")
    (home / ".loom").mkdir()
    (home / ".loom" / "config.json").write_text(json.dumps({"url": "u", "token": "t"}))
    pristine = _snapshot(home)

    assert _install("--client", client, "--no-record-sessions") == 0
    first = _snapshot(home)
    capsys.readouterr()
    assert _install("--client", client, "--no-record-sessions") == 0
    assert _snapshot(home) == first
    assert f"✓ {client}: code hook unchanged → " in capsys.readouterr().out

    assert _remove(client) == 0
    after = _snapshot(home)
    # ~/.loom/config.json keeps the url and token other clients read.
    assert after.pop(".loom/config.json") == first[".loom/config.json"]
    pristine.pop(".loom/config.json")
    assert after == pristine
    assert not (home / ".loom" / "code-hook").exists() or not any(
        (home / ".loom" / "code-hook").iterdir()
    )
    capsys.readouterr()
    assert _remove(client) == 0
    assert capsys.readouterr().out == f"{client}: nothing to remove\n"


def test_remove_prints_one_line_per_thing_it_removes(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    (_bundle(home, "1.2.250") / "hooks").mkdir(parents=True)
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    assert wrapper.is_file()
    capsys.readouterr()
    assert _remove("cursor") == 0
    assert capsys.readouterr().out.splitlines() == [
        "✓ cursor: removed the code hook entries from ~/.cursor/hooks.json",
        "✓ cursor: removed MCP entry 'loom' from ~/.cursor/mcp.json",
        f"✓ cursor: removed the capture wrapper ~/.loom/code-hook/{VERSION}/cursor/"
        "loom-session-hook.sh",
        "✓ removed code-hook bundle 1.2.250 (no client names it)",
        f"✓ removed code-hook bundle {VERSION} (no client names it)",
    ]
    assert not (home / ".cursor" / "hooks.json").exists()
    assert (home / ".loom" / "config.json").is_file()


def test_remove_leaves_an_mcp_entry_install_did_not_write(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mcp = home / ".gemini" / "settings.json"
    mcp.parent.mkdir()
    text = json.dumps({"mcpServers": {"loom": {"httpUrl": "https://other/mcp"}}}, indent=2)
    mcp.write_text(text + "\n")
    assert _remove("gemini") == 0
    assert mcp.read_text() == text + "\n"
    out = capsys.readouterr().out
    assert "left 'loom' in ~/.gemini/settings.json" in out
    assert "delete it by hand" in out


def test_a_newer_bundle_moves_the_entries_and_prunes_the_old_version(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "copilot") == 0
    path = home / ".copilot" / "hooks" / "loom-code-hook.json"
    old = _bundle(home, "1.2.250")
    _bundle(home).rename(old)
    path.write_text(path.read_text().replace(f"/{VERSION}/", "/1.2.250/"))
    capsys.readouterr()
    assert _install("--client", "copilot") == 0
    out = capsys.readouterr().out
    assert f"✓ copilot: code hook updated 1.2.250 → {VERSION} → ~/.copilot/hooks/" in out
    assert "  Stop recording: LOOM_SHUNT_REPORT=off" in out
    assert "✓ removed code-hook bundle 1.2.250 (no client names it)" in out
    assert not old.exists()
    assert "/1.2.250/" not in path.read_text()


def test_capture_moves_to_a_newer_bundle_and_is_not_reported_removed(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    path = home / ".cursor" / "hooks.json"
    old = _bundle(home, "1.2.250")
    _bundle(home).rename(old)
    path.write_text(path.read_text().replace(f"/{VERSION}/", "/1.2.250/"))
    capsys.readouterr()
    assert _install("--client", "cursor") == 0
    out = capsys.readouterr().out
    assert "removed transcript capture" not in out
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    assert (
        f"✓ cursor: transcript capture → ~/.cursor/hooks.json (sessionEnd runs "
        f"~/.loom/code-hook/{VERSION}/cursor/loom-session-hook.sh)" in out
    )
    assert json.loads(path.read_text())["hooks"]["sessionEnd"] == _cursor_session_end(
        home, capture=True
    )
    assert wrapper.is_file()
    assert "✓ removed code-hook bundle 1.2.250 (no client names it)" in out
    assert not old.exists()


def test_an_unreadable_hook_config_keeps_every_bundle(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """It may name any bundle version, so pruning one could break that client's hook."""
    old = _bundle(home, "1.2.250")
    old.mkdir(parents=True)
    (home / ".gemini").mkdir()
    (home / ".gemini" / "settings.json").write_bytes(b'{"hooks": "\xff"}')
    hooks.prune_bundles()
    assert old.is_dir()
    assert capsys.readouterr().out.startswith(
        "code-hook bundles kept: could not read ~/.gemini/settings.json ("
    )


def test_a_bundle_that_cannot_be_removed_is_named_and_the_run_goes_on(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _bundle(home, "1.2.250").mkdir(parents=True)

    def refuse(path: Path) -> None:
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(hooks.shutil, "rmtree", refuse)
    assert _remove("gemini") == 0
    out = capsys.readouterr()
    assert out.out == "gemini: nothing to remove\n"
    assert "could not remove code-hook bundle 1.2.250 ([Errno 13] Permission denied" in out.err


# ---- output and choices --------------------------------------------------------------


def test_the_first_install_prints_what_the_hook_does_and_records(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "copilot") == 0
    out = capsys.readouterr().out
    node = _node()
    block = (
        "✓ copilot: code hook → ~/.copilot/hooks/loom-code-hook.json "
        "(preToolUse: bash, view, grep, rg; sessionEnd)\n"
        f"  runs {node} ~/.loom/code-hook/{VERSION}/hooks/loom-code-shunt.mjs\n"
        "  experimental, checked with GitHub Copilot CLI 1.0.125; view, grep and rg are "
        "observed, never refused\n"
        "  Code lookups and the paths and line ranges of local reads and searches the hook "
        "checks are recorded per session; the repository's maintainers can see them.\n"
        "  Hook off for one repository: git config loom.codeShunt off    "
        "Hook off everywhere: LOOM_CODE_SHUNT=off (reads are still recorded)\n"
        "  Stop recording: LOOM_SHUNT_REPORT=off (in the environment GitHub Copilot CLI "
        "starts in)\n"
        "  Check: loom doctor --client\n"
        "  Remove: loom install --remove --client copilot\n"
    )
    assert block in out


def test_a_dry_run_writes_nothing(home: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _install("--client", "gemini", "copilot", "opencode", "--dry-run") == 0
    assert not any(p.is_file() for p in home.rglob("*"))
    out = capsys.readouterr().out
    assert 'would set under "hooks" in ~/.gemini/settings.json:\n{\n  "BeforeTool": [' in out
    assert 'would set under "hooks" in ~/.copilot/hooks/loom-code-hook.json:\n{' in out
    assert (
        "would write the code hook plugin ~/.config/opencode/plugins/loom-code-hook/server.js"
        in out
    )
    assert TOKEN not in out


def test_a_dry_run_prints_no_credential_the_hook_configuration_holds(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Gemini CLI's settings.json also holds MCP entries: the token of an earlier install
    and other servers' credentials."""
    settings = home / ".gemini" / "settings.json"
    settings.parent.mkdir()
    doc = {
        "mcpServers": {
            "loom": {
                "httpUrl": "https://loom.test/mcp",
                "headers": {"Authorization": "Bearer OLD-SECRET"},
            },
            "other": {"httpUrl": "https://o/mcp", "headers": {"X-Api-Key": "OTHER-SECRET"}},
        }
    }
    settings.write_text(json.dumps(doc, indent=2) + "\n")
    assert _install("--client", "gemini", "--dry-run") == 0
    out = capsys.readouterr().out
    assert 'would set under "hooks" in ~/.gemini/settings.json:' in out
    for secret in (TOKEN, "OLD-SECRET", "OTHER-SECRET"):
        assert secret not in out
    assert json.loads(settings.read_text()) == doc


def test_no_hook_writes_the_mcp_entry_only(home: Path) -> None:
    assert _install("--client", "gemini", "--no-hook") == 0
    written = json.loads((home / ".gemini" / "settings.json").read_text())
    assert "hooks" not in written and "loom" in written["mcpServers"]
    assert not (home / ".loom").exists()


@pytest.mark.parametrize(
    ("argv", "terminal"),
    [((), False), ((), True), (("--client", "gemini", "--no-hook"), False)],
)
def test_a_run_that_leaves_an_installed_hook_gives_it_the_runs_token(
    home: Path,
    argv: tuple[str, ...],
    terminal: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Auto-detect, which neither offers nor asks about a hook a client has, or --no-hook:
    the hook stays as it is, and reads the token the new MCP entry carries."""
    assert _install("--client", "gemini") == 0
    settings = home / ".gemini" / "settings.json"
    entries = json.loads(settings.read_text())["hooks"]
    capsys.readouterr()
    monkeypatch.setattr(sys.stdin, "isatty", lambda: terminal, raising=False)
    monkeypatch.setattr("builtins.input", lambda prompt: pytest.fail(prompt))
    renewed = _token(["team-b"])
    assert _install(*argv, token=renewed) == 0
    out = capsys.readouterr().out
    assert json.loads((home / ".loom" / "config.json").read_text())["token"] == renewed
    doc = json.loads(settings.read_text())
    assert doc["mcpServers"]["loom"]["headers"]["Authorization"] == f"Bearer {renewed}"
    assert doc["hooks"] == entries
    assert "To add the code hook" not in out
    assert "✓ gemini: wrote url + token → " in out


def test_a_config_json_that_already_holds_the_run_is_made_owner_only(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = home / ".loom" / "config.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"url": "https://loom.test", "token": TOKEN}, indent=2) + "\n")
    config.chmod(0o644)
    assert _install("--client", "gemini") == 0
    assert config.stat().st_mode & 0o777 == 0o600
    assert f"✓ gemini: made {config} owner-only (0600)" in capsys.readouterr().out


@pytest.mark.parametrize("hook", ["--hook", "--no-hook"])
@pytest.mark.parametrize(
    ("clients", "reader"),
    [(["gemini", "copilot"], "gemini"), (["codex", "gemini"], "codex capture")],
    ids=["hook-clients", "codex"],
)
def test_a_config_json_that_cannot_be_read_is_named_once_a_run(
    home: Path,
    hook: str,
    clients: list[str],
    reader: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(cli, "_install_codex_mcp", lambda **kwargs: True)
    assert _install("--client", *clients) == 0
    (home / ".loom" / "config.json").write_text("not json")
    capsys.readouterr()
    assert _install("--client", *clients, hook) == 1
    err = capsys.readouterr().err
    assert err.count("could not read") == 1
    assert f"ERROR ({reader}): could not read" in err
    hooked = [c for c in clients if c != "codex"]
    for client in hooked:
        assert f"ERROR ({client}): the hook reads its server and token from that file" in err
    assert f"failed: {', '.join(hooked)}" in err


def test_a_dry_run_with_codex_and_a_hook_client_previews_config_json_once(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "_install_codex_mcp", lambda **kwargs: True)
    assert _install("--client", "codex", "gemini", "--dry-run") == 0
    out = capsys.readouterr().out
    assert out.count(f"would write to: {home / '.loom' / 'config.json'}") == 1


def test_auto_detect_without_a_terminal_writes_mcp_only_and_says_how_to_add_the_hook(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (home / ".gemini").mkdir()
    (home / ".gemini" / "settings.json").write_text("{}\n")
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    assert cli._cmd_install(parser.parse_args(["--token", TOKEN])) == 0
    assert "To add the code hook: loom install --client gemini" in capsys.readouterr().out
    assert "hooks" not in json.loads((home / ".gemini" / "settings.json").read_text())


def test_auto_detect_on_a_terminal_asks_and_installs_on_yes(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (home / ".gemini").mkdir()
    (home / ".gemini" / "settings.json").write_text("{}\n")
    (home / ".copilot").mkdir()
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    asked: list[str] = []

    def answer(prompt: str) -> str:
        asked.append(prompt)
        return "y" if "Gemini CLI" in prompt else "n"

    monkeypatch.setattr("builtins.input", answer)
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    assert cli._cmd_install(parser.parse_args(["--token", TOKEN])) == 0
    assert "hooks" in json.loads((home / ".gemini" / "settings.json").read_text())
    assert not (home / ".copilot" / "hooks").exists()
    copilot = next(p for p in asked if "GitHub Copilot CLI" in p)
    assert copilot == (
        "Add the Loom code hook for GitHub Copilot CLI? It answers whole-file reads and "
        "one-file symbol searches from the code index, and records the paths of the reads "
        "and searches it checks; the repository's maintainers can see them. Experimental, "
        "checked with GitHub Copilot CLI 1.0.125; view, grep and rg are observed, never "
        "refused. [y/N] "
    )


def test_hook_with_auto_detect_installs_every_detected_hook_without_asking(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (home / ".gemini").mkdir()
    (home / ".gemini" / "settings.json").write_text("{}\n")
    (home / ".copilot").mkdir()
    monkeypatch.setattr("builtins.input", lambda prompt: pytest.fail(prompt))
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    assert cli._cmd_install(parser.parse_args(["--token", TOKEN, "--hook"])) == 0
    assert (home / ".copilot" / "hooks" / "loom-code-hook.json").is_file()
    assert "hooks" in json.loads((home / ".gemini" / "settings.json").read_text())


def test_the_cursor_question_carries_the_observed_read(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    asked: list[str] = []
    monkeypatch.setattr("builtins.input", lambda prompt: asked.append(prompt) or "n")
    assert hooks.chosen_clients(["cursor"], named=False, hook=None, dry_run=False) == []
    assert (
        "checked with Cursor (Grok Build) 3.34.14, 3.34.23; Read is observed, never refused"
        in asked[0]
    )


@pytest.mark.parametrize("terminal", [True, False], ids=["terminal", "no-terminal"])
def test_auto_detect_offers_the_code_hook_to_a_cursor_with_only_transcript_capture(
    home: Path,
    terminal: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Capture's wrapper names the bundle but is not the code hook, so auto-detect still
    asks about the hook, or prints the command that adds it."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    capture = {"sessionEnd": [{"command": f"'{wrapper}'", "timeout": 150}]}
    path.write_text(json.dumps({"version": 1, "hooks": capture}))
    monkeypatch.setattr(sys.stdin, "isatty", lambda: terminal, raising=False)
    asked: list[str] = []
    monkeypatch.setattr("builtins.input", lambda prompt: asked.append(prompt) or "n")
    assert _install() == 0
    out = capsys.readouterr().out
    assert [p.startswith("Add the Loom code hook for Cursor (Grok Build)?") for p in asked] == (
        [True] if terminal else []
    )
    assert ("To add the code hook: loom install --client cursor\n" in out) is not terminal
    assert json.loads(path.read_text())["hooks"] == capture


def test_hook_on_a_plugin_client_says_the_plugin_ships_it(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "_install_claude_code_mcp", lambda **kwargs: True)
    monkeypatch.setattr(cli, "_install_claude_code_capture", lambda *a, **k: True)
    assert _install("--client", "claude-code", "--hook") == 0
    assert (
        "Claude Code: the code hook ships with the plugin; --hook has no effect"
        in capsys.readouterr().out
    )


def test_cursor_capture_asks_the_record_sessions_question_and_writes_its_wrapper(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda prompt: "y")
    assert _install("--client", "cursor") == 0
    out = capsys.readouterr().out
    # The Cursor plugin has no capture hooks: off, Loom keeps nothing of its conversations.
    assert common.CURSOR_RECORD_SESSIONS_COPY in out
    assert common.RECORD_SESSIONS_COPY not in out
    assert "turns are stored once namespace team-a has Record conversations on" in out
    assert "✓ cursor: wrote url + token → " in out
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    assert wrapper.stat().st_mode & 0o777 == 0o700
    text = wrapper.read_text()
    assert "export LOOM_BASE_URL='https://loom.test' LOOM_NAMESPACE='team-a'" in text
    assert f"exec '{_bundle(home)}/cursor/cursor-session-hook.sh' \"$@\"" in text
    assert TOKEN not in text
    written = json.loads((home / ".cursor" / "hooks.json").read_text())
    assert written["hooks"]["sessionEnd"] == _cursor_session_end(home, capture=True)


def test_cursor_capture_is_kept_on_a_rerun_and_goes_with_no_record_sessions(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    hooks_json = home / ".cursor" / "hooks.json"
    written = hooks_json.read_bytes()
    capsys.readouterr()
    # A rerun on a terminal keeps the stored answer without asking again.
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda prompt: pytest.fail(prompt))
    assert _install("--client", "cursor") == 0
    assert hooks_json.read_bytes() == written
    assert "transcript capture" not in capsys.readouterr().out
    capsys.readouterr()
    assert _install("--client", "cursor", "--no-record-sessions") == 0
    assert json.loads(hooks_json.read_text())["hooks"]["sessionEnd"] == _cursor_session_end(
        home, capture=False
    )
    assert not (_bundle(home) / "cursor" / "loom-session-hook.sh").exists()
    assert (
        f"✓ cursor: removed transcript capture ~/.loom/code-hook/{VERSION}/cursor/"
        "loom-session-hook.sh\n" in capsys.readouterr().out
    )


def test_hook_and_record_sessions_on_auto_detect_install_cursor_capture_with_its_hook(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (home / ".cursor").mkdir()
    assert _install("--hook", "--record-sessions") == 0
    written = json.loads((home / ".cursor" / "hooks.json").read_text())
    assert written["hooks"]["sessionEnd"] == _cursor_session_end(home, capture=True)
    assert "cursor: transcript capture installs with" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "argv", [[], ["--client", "cursor", "--no-hook"]], ids=["auto-detect", "no-hook"]
)
def test_record_sessions_for_a_cursor_without_its_hook_says_how_to_install_capture(
    home: Path, argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    line = (
        "cursor: transcript capture installs with Cursor's code hook: "
        "loom install --client cursor --record-sessions\n"
    )
    (home / ".cursor").mkdir()
    assert _install(*argv, "--record-sessions") == 0
    assert line in capsys.readouterr().out
    assert not (home / ".cursor" / "hooks.json").exists()
    assert "loom" in json.loads((home / ".cursor" / "mcp.json").read_text())["mcpServers"]
    # Installed capture: the command would change nothing, so it is not printed.
    assert _install("--client", "cursor", "--record-sessions") == 0
    capsys.readouterr()
    assert _install(*argv, "--record-sessions") == 0
    assert "transcript capture" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "argv", [[], ["--client", "cursor", "--no-hook"]], ids=["auto-detect", "no-hook"]
)
def test_no_record_sessions_for_a_cursor_without_its_hook_says_capture_stays_on(
    home: Path, argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    line = (
        "cursor: transcript capture stays on; a run that installs Cursor's code hook takes "
        "it out: loom install --client cursor --no-record-sessions\n"
    )
    (home / ".cursor").mkdir()
    assert _install(*argv, "--no-record-sessions") == 0
    assert line not in capsys.readouterr().out
    assert _install("--client", "cursor", "--record-sessions") == 0
    hooks_json = home / ".cursor" / "hooks.json"
    written = hooks_json.read_bytes()
    capsys.readouterr()
    assert _install(*argv, "--no-record-sessions") == 0
    assert line in capsys.readouterr().out
    assert hooks_json.read_bytes() == written
    assert "sessionEnd" in json.loads(written)["hooks"]


def test_a_users_own_session_hook_is_not_taken_for_loom_capture(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a path into an installed bundle marks Loom's capture as installed, so the
    question is still asked, and a no adds no capture entry and leaves the user's entry as
    it was."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    mine = {"command": "~/.cursor/loom-session-hook.sh"}
    path.write_text(json.dumps({"version": 1, "hooks": {"sessionEnd": [mine]}}))
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    asked: list[str] = []
    monkeypatch.setattr("builtins.input", lambda prompt: asked.append(prompt) or "n")
    assert _install("--client", "cursor") == 0
    assert asked == ["Keep full session transcripts? [y/N] "]
    assert json.loads(path.read_text())["hooks"]["sessionEnd"] == [
        mine,
        *_cursor_session_end(home, capture=False),
    ]


def test_a_dry_run_says_capture_would_be_installed(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions", "--dry-run") == 0
    out = capsys.readouterr().out
    wrapper = f"~/.loom/code-hook/{VERSION}/cursor/loom-session-hook.sh"
    assert (
        f"would install transcript capture → ~/.cursor/hooks.json (sessionEnd runs {wrapper})"
        in out
    )
    assert "✓" not in out and "Record conversations" not in out
    assert not any(p.is_file() for p in home.rglob("*"))


def test_codex_and_cursor_ask_the_record_sessions_question_once_with_both_copies(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "_install_codex_mcp", lambda **kwargs: True)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    asked: list[str] = []
    monkeypatch.setattr("builtins.input", lambda prompt: asked.append(prompt) or "y")
    assert _install("--client", "cursor", "codex") == 0
    assert asked == ["Keep full session transcripts? [y/N] "]
    out = capsys.readouterr().out
    assert "The answer applies to Codex and Cursor (Grok Build).\n" in out
    assert f"Cursor (Grok Build): {common.CURSOR_RECORD_SESSIONS_COPY}" in out
    assert json.loads((home / ".loom" / "config.json").read_text())["record_sessions"] is True
    assert "sessionEnd" in json.loads((home / ".cursor" / "hooks.json").read_text())["hooks"]


def test_a_no_for_codex_and_cursor_takes_out_a_stored_cursor_capture_and_says_so(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    capsys.readouterr()
    monkeypatch.setattr(cli, "_install_codex_mcp", lambda **kwargs: True)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda prompt: "n")
    assert _install("--client", "codex", "cursor") == 0
    out = capsys.readouterr().out
    assert "The answer applies to Codex and Cursor (Grok Build)." in out
    assert "✓ cursor: removed transcript capture ~/.loom/code-hook/" in out
    written = json.loads((home / ".cursor" / "hooks.json").read_text())
    assert written["hooks"]["sessionEnd"] == _cursor_session_end(home, capture=False)


def test_capture_is_reported_when_hooks_json_takes_its_entry(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A hooks.json that refuses the entry gets no wrapper and no line; once it takes the
    entry, the rerun says capture is installed."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    text = '// mine\n{"version": 1, "hooks": {"stop": [{"command": "x"}]}}\n'
    path.write_text(text)
    assert _install("--client", "cursor", "--record-sessions") == 1
    captured = capsys.readouterr()
    assert "transcript capture →" not in captured.out
    assert "ERROR (cursor): ~/.cursor/hooks.json holds comments" in captured.err
    assert path.read_text() == text
    assert not (_bundle(home) / "cursor" / "loom-session-hook.sh").exists()
    path.write_text(text.removeprefix("// mine\n"))
    assert _install("--client", "cursor", "--record-sessions") == 0
    out = capsys.readouterr().out
    assert "✓ cursor: transcript capture → ~/.cursor/hooks.json" in out
    assert "turns are stored once namespace team-a has Record conversations on" in out
    assert "sessionEnd" in json.loads(path.read_text())["hooks"]


def test_capture_is_reported_when_hooks_json_lost_its_entry_and_the_wrapper_stayed(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "cursor", "--record-sessions") == 0
    path = home / ".cursor" / "hooks.json"
    path.write_text('{"version": 1, "hooks": {}}\n')
    capsys.readouterr()
    assert _install("--client", "cursor", "--record-sessions") == 0
    assert "✓ cursor: transcript capture → ~/.cursor/hooks.json" in capsys.readouterr().out
    assert "sessionEnd" in json.loads(path.read_text())["hooks"]


def test_cursor_capture_needs_a_token_with_one_namespace(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    args = parser.parse_args(
        ["--client", "cursor", "--record-sessions", "--token", _token(["a", "b"])]
    )
    assert cli._cmd_install(args) == 0
    assert "does not name exactly one namespace" in capsys.readouterr().out
    written = json.loads((home / ".cursor" / "hooks.json").read_text())
    assert written["hooks"]["sessionEnd"] == _cursor_session_end(home, capture=False)


@pytest.mark.parametrize("argv", [[], ["--record-sessions"]], ids=["stored", "yes"])
def test_a_rerun_with_a_token_for_several_namespaces_keeps_the_stored_capture(
    home: Path, argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The wrapper names the namespace it was installed for; the rerun leaves it and its
    hooks.json entry as they are, and gives config.json the run's token."""
    assert _install("--client", "cursor", "--record-sessions") == 0
    hooks_json = home / ".cursor" / "hooks.json"
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    written, script = hooks_json.read_bytes(), wrapper.read_bytes()
    capsys.readouterr()
    renewed = _token(["a", "b"])
    assert _install("--client", "cursor", *argv, token=renewed) == 0
    out = capsys.readouterr().out
    assert hooks_json.read_bytes() == written
    assert wrapper.read_bytes() == script
    assert (
        "cursor: transcript capture kept as it is: the token does not name exactly one "
        "namespace\n" in out
    )
    assert "removed transcript capture" not in out
    assert "was not installed" not in out
    assert json.loads((home / ".loom" / "config.json").read_text())["token"] == renewed


# ---- failures ------------------------------------------------------------------------


def test_the_cursor_self_test_refuses_when_the_hook_prints_another_allow(
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FAKE_ALLOW", '{"permission":"allow"}')
    monkeypatch.setenv("FAKE_HOOK", "{}")
    assert _install("--client", "cursor", "--no-record-sessions") == 1
    err = capsys.readouterr().err
    assert (
        "ERROR (cursor): the code hook did not print Cursor's allow output, so it was not "
        "installed" in err
    )
    assert "installed: none; failed: cursor" in err
    assert not (home / ".cursor" / "hooks.json").exists()


@pytest.mark.parametrize("failure", ["no_node", "self_test"])
@pytest.mark.parametrize("stored", [False, True], ids=["new", "stored"])
def test_a_cursor_hook_that_fails_installs_no_transcript_capture(
    home: Path,
    stored: bool,
    failure: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Capture's entry goes into hooks.json in the code hook's own write, so a hook that
    is not installed leaves the file as it was and writes no wrapper. It says so unless a
    capture is installed, which stays as it is."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    path.write_text('{"version": 1, "hooks": {"stop": [{"command": "x"}]}}\n')
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    if stored:
        assert _install("--client", "cursor", "--record-sessions") == 0
        capsys.readouterr()
    written = path.read_bytes()
    script = wrapper.read_bytes() if stored else None
    if failure == "no_node":
        monkeypatch.setattr(hooks.shutil, "which", lambda name: None)
    else:
        monkeypatch.setenv("FAKE_ALLOW", '{"permission":"allow"}')
        monkeypatch.setenv("FAKE_HOOK", "{}")
    assert _install("--client", "cursor", "--record-sessions") == 1
    out, err = capsys.readouterr()
    said = "cursor: transcript capture was not installed: it installs with the code hook\n"
    assert (said in out) is not stored
    assert "ERROR (cursor): " in err
    assert "installed: none; failed: cursor" in err
    assert path.read_bytes() == written
    assert (wrapper.read_bytes() if wrapper.exists() else None) == script
    assert (home / ".cursor" / "mcp.json").is_file()


@pytest.mark.parametrize(
    ("failure", "dry_run"),
    [("no_node", False), ("self_test", False), ("no_node", True)],
    ids=["no_node", "self_test", "no_node-dry_run"],
)
@pytest.mark.parametrize("hook", [False, True], ids=["capture-only", "with-hook"])
def test_no_record_sessions_takes_cursor_capture_out_when_the_hook_fails(
    home: Path,
    hook: bool,
    failure: str,
    dry_run: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Turning capture off needs neither Node nor a passing self-test: its entry and
    wrapper go, every other entry of hooks.json stays as it was, Loom's code hook included,
    and the failure exits 1. A dry run says what it would remove and changes nothing."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    capture = {"command": f"'{wrapper}'", "timeout": 150}
    mine = {"command": "./hooks/audit.sh"}
    if hook:
        assert _install("--client", "cursor", "--record-sessions") == 0
        doc = json.loads(path.read_text())
    else:
        # Capture alone: a hooks.json whose code hook was never installed.
        wrapper.parent.mkdir(parents=True)
        wrapper.write_text("#!/usr/bin/env bash\n")
        doc = {"version": 1, "hooks": {"sessionEnd": [capture]}}
    doc["hooks"]["sessionEnd"].append(mine)
    doc["hooks"]["stop"] = [mine]
    path.write_text(json.dumps(doc, indent=2) + "\n")
    capsys.readouterr()
    if failure == "no_node":
        monkeypatch.setattr(hooks.shutil, "which", lambda name: None)
        error = (
            "the code hook needs Node 18 or newer on PATH (found: none), so it was not installed"
        )
    else:
        monkeypatch.setenv("FAKE_ALLOW", '{"permission":"allow"}')
        monkeypatch.setenv("FAKE_HOOK", "{}")
        error = "the code hook did not print Cursor's allow output, so it was not installed"
    written = path.read_bytes()
    argv = ["--client", "cursor", "--no-record-sessions", *(["--dry-run"] if dry_run else [])]
    assert _install(*argv) == 1
    out, err = capsys.readouterr()
    removed = f"~/.loom/code-hook/{VERSION}/cursor/loom-session-hook.sh\n"
    assert f"ERROR (cursor): {error}\n" in err
    assert "installed: none; failed: cursor" in err
    if dry_run:
        assert "would remove transcript capture's entries from ~/.cursor/hooks.json\n" in out
        assert f"would remove transcript capture {removed}" in out
        assert path.read_bytes() == written
        assert wrapper.is_file()
        return
    assert f"✓ cursor: removed transcript capture {removed}" in out
    doc["hooks"]["sessionEnd"].remove(capture)
    assert json.loads(path.read_text()) == doc
    assert not wrapper.exists()


def test_a_cursor_capture_named_outside_an_event_list_is_left_when_the_hook_fails(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Only entries in an event's list are taken out, as a working hook's run does: a
    sessionEnd that is one object naming the wrapper leaves the file as it is, so the
    wrapper stays too."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    wrapper.parent.mkdir(parents=True)
    wrapper.write_text("#!/usr/bin/env bash\n")
    capture = {"command": f"'{wrapper}'", "timeout": 150}
    path.write_text(json.dumps({"version": 1, "hooks": {"sessionEnd": capture}}, indent=2))
    written, inode = path.read_bytes(), path.stat().st_ino
    monkeypatch.setattr(hooks.shutil, "which", lambda name: None)
    assert _install("--client", "cursor", "--no-record-sessions") == 1
    out, err = capsys.readouterr()
    assert "ERROR (cursor): the code hook needs Node 18 or newer on PATH (found: none)" in err
    assert "removed transcript capture" not in out
    assert path.read_bytes() == written
    assert path.stat().st_ino == inode  # not rewritten
    assert wrapper.is_file()


def test_a_cursor_capture_that_cannot_be_taken_out_is_named_and_left(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A hooks.json with comments cannot be rewritten: the no to capture names it, with a
    hint that names the capture wrapper alone, and leaves it and the wrapper as they are."""
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir()
    wrapper = _bundle(home) / "cursor" / "loom-session-hook.sh"
    wrapper.parent.mkdir(parents=True)
    wrapper.write_text("#!/usr/bin/env bash\n")
    capture = {"command": f"'{wrapper}'", "timeout": 150}
    text = "// mine\n" + json.dumps({"version": 1, "hooks": {"sessionEnd": [capture]}}) + "\n"
    path.write_text(text)
    written = path.read_bytes()
    monkeypatch.setattr(hooks.shutil, "which", lambda name: None)
    assert _install("--client", "cursor", "--no-record-sessions") == 1
    out, err = capsys.readouterr()
    assert (
        "cursor: transcript capture was not taken out: ~/.cursor/hooks.json holds comments, "
        "which `loom install` cannot keep when it rewrites the file; the file was not changed. "
        "Delete the entries that name ~/.loom/code-hook/<version>/cursor/loom-session-hook.sh "
        "yourself.\n" in err
    )
    assert "ERROR (cursor): the code hook needs Node 18 or newer on PATH (found: none)" in err
    assert "removed transcript capture" not in out
    assert path.read_bytes() == written
    assert wrapper.is_file()


@pytest.mark.skipif(REAL_NODE is None, reason="needs node on PATH")
def test_the_shipped_hook_passes_the_cursor_self_test(home: Path) -> None:
    bundle, _ = hooks.install_bundle(dry_run=False)
    assert REAL_NODE
    hooks._cursor_self_test(REAL_NODE, bundle)


@pytest.mark.parametrize("version", ["v16.20.0", ""])
def test_an_old_or_missing_node_skips_the_hook_and_still_writes_mcp(
    home: Path,
    version: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if version:
        monkeypatch.setenv("FAKE_NODE_VERSION", version)
    else:
        monkeypatch.setattr(hooks.shutil, "which", lambda name: None)
    assert _install("--client", "gemini", "copilot") == 1
    captured = capsys.readouterr()
    err = captured.err
    found = f"{version} at " if version else "none"
    assert f"ERROR (gemini): the code hook needs Node 18 or newer on PATH (found: {found}" in err
    assert "installed: none; failed: gemini, copilot" in err
    # The MCP entries were written, and load only once the clients restart.
    assert "Restart the affected client(s) to load Loom" in captured.out
    assert "hooks" not in json.loads((home / ".gemini" / "settings.json").read_text())
    assert (home / ".copilot" / "mcp-config.json").is_file()
    assert not (home / ".copilot" / "hooks").exists()


def test_a_failing_client_does_not_stop_the_next(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = home / ".gemini" / "settings.json"
    settings.parent.mkdir()
    settings.write_text('{"hooks": {"BeforeTool": {"not": "a list"}}}\n')
    assert _install("--client", "gemini", "copilot") == 1
    err = capsys.readouterr().err
    assert 'ERROR (gemini): ~/.gemini/settings.json: "hooks.BeforeTool" is not a list' in err
    assert "installed: copilot; failed: gemini" in err
    assert (home / ".copilot" / "hooks" / "loom-code-hook.json").is_file()


def test_a_config_with_comments_is_refused_with_the_entries_to_add(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = home / ".gemini" / "settings.json"
    settings.parent.mkdir()
    text = '{\n  // mine\n  "ui": {}\n}\n'
    settings.write_text(text)
    failed = hooks.install_hooks(
        ["gemini"],
        ["gemini"],
        server_url="https://loom.test",
        token=TOKEN,
        dry_run=False,
        record_sessions=cli.RecordSessions(None, []),
    )
    assert failed == ["gemini"]
    err = capsys.readouterr().err
    assert "~/.gemini/settings.json holds comments" in err
    assert 'Add this under "hooks" yourself:' in err and '"BeforeTool"' in err
    assert settings.read_text() == text


@pytest.mark.parametrize(
    ("client", "waiting", "line"),
    [
        ("gemini", False, "gemini: the code hook supports macOS and Linux in this build"),
        ("cursor", False, "cursor: the code hook supports macOS and Linux in this build"),
        # A client whose hook installs on no platform yet: the line does not name one.
        ("cursor", True, f"cursor: {ALLOW_UNVERIFIED}"),
    ],
    ids=["gemini", "cursor", "waiting"],
)
def test_windows_writes_mcp_only(
    home: Path,
    tmp_path: Path,
    client: str,
    waiting: bool,
    line: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if waiting:
        request.getfixturevalue("cursor_unverified")
    mcp = tmp_path / f"{client}.json"
    monkeypatch.setattr(cli, "resolve_install_path", lambda _client: mcp)
    monkeypatch.setattr(sys, "platform", "win32")
    assert _install("--client", client) == 0
    assert f"{line}\n" in capsys.readouterr().out
    assert "hooks" not in json.loads(mcp.read_text())
    assert not (home / ".loom").exists()


def test_a_missing_bundle_fails_the_client(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(hooks, "BUNDLE", tmp_path / "absent")
    assert _install("--client", "copilot") == 1
    assert (
        "ERROR (copilot): this loom has no code-hook bundle (integrations/code-hook); "
        "reinstall loom" in capsys.readouterr().err
    )


def test_remove_refuses_other_clients_with_their_own_command(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _remove("claude-code", "cursor") == 2
    err = capsys.readouterr().err
    assert "claude plugin uninstall clickhouse-loom@loom" in err
    assert _remove("codex") == 2
    assert "codex plugin remove loom@loom" in capsys.readouterr().err
    parser = argparse.ArgumentParser()
    cli._add_install_flags(parser)
    assert cli._cmd_install(parser.parse_args(["--remove"])) == 2
    assert "--remove needs --client" in capsys.readouterr().err


def test_remove_goes_on_after_a_client_whose_mcp_file_cannot_be_read(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "copilot", "gemini") == 0
    mcp = home / ".copilot" / "mcp-config.json"
    mcp.write_bytes(b'{"mcpServers": "\xff"}')
    capsys.readouterr()
    assert _remove("copilot", "gemini") == 1
    captured = capsys.readouterr()
    assert "ERROR (copilot): could not read ~/.copilot/mcp-config.json (" in captured.err
    # Copilot's files are all read before one is changed: its hook file stays.
    assert (home / ".copilot" / "hooks" / "loom-code-hook.json").is_file()
    assert "✓ copilot:" not in captured.out
    assert "✓ gemini: removed MCP entry 'loom' from ~/.gemini/settings.json" in captured.out
    assert not (home / ".gemini" / "settings.json").exists()


def test_remove_gives_back_a_crlf_opencode_jsonc_byte_for_byte(home: Path) -> None:
    config = home / ".config" / "opencode" / "opencode.jsonc"
    config.parent.mkdir(parents=True)
    text = b'{\r\n  // keep\r\n  "theme": "dark"\r\n}\r\n'
    config.write_bytes(text)
    assert _install("--client", "opencode") == 0
    assert b'"loom": {\r\n' in config.read_bytes()
    assert _remove("opencode") == 0
    assert config.read_bytes() == text


def test_a_filesystem_error_fails_one_client_and_the_run_goes_on(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _install("--client", "opencode", "gemini") == 0

    def refuse(path: Path) -> None:
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(hooks.shutil, "rmtree", refuse)
    capsys.readouterr()
    assert _remove("opencode", "gemini") == 1
    captured = capsys.readouterr()
    assert "ERROR (opencode): [Errno 13] Permission denied: " in captured.err
    assert "✓ gemini: removed the code hook entries from ~/.gemini/settings.json" in captured.out


# ---- the JSONC removal ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # A closing brace on a line of its own: the bytes come back, comment included.
        ('{\n  // keep\n  "theme": "dark"\n}\n', '{\n  // keep\n  "theme": "dark"\n}\n'),
        # The same with CRLF line endings.
        (
            '{\r\n  // keep\r\n  "theme": "dark"\r\n}\r\n',
            '{\r\n  // keep\r\n  "theme": "dark"\r\n}\r\n',
        ),
        # A compact object keeps the newline the insert put before its closing brace.
        (
            '{"mcp": {"servers": {"other": {"url": "x"}}}}',
            '{"mcp": {"servers": {"other": {"url": "x"}\n}}}',
        ),
        ("{}", "{\n}"),
        # A section the removal leaves empty goes, though the user created it.
        (
            '{"mcp": {"servers": {}, "other": 1}, "theme": "dark",}',
            '{"mcp": { "other": 1}, "theme": "dark",}',
        ),
    ],
)
def test_remove_nested_key_takes_out_what_upsert_added(text: str, expected: str) -> None:
    entry = {"type": "remote", "url": "http://h"}
    added, _ = upsert_nested_key(text, ("mcp", "servers"), "loom", entry)
    removed, value = remove_nested_key(added, ("mcp", "servers"), "loom")
    assert value == entry
    assert removed == expected
    assert remove_nested_key(removed, ("mcp", "servers"), "loom") == (removed, None)


def test_remove_nested_key_drops_sections_it_empties_and_keeps_the_rest() -> None:
    text = '{\n  "a": 1, // one\n  "mcp": {"servers": {"loom": {"url": "x"}}},\n  "b": 2\n}\n'
    removed, value = remove_nested_key(text, ("mcp", "servers"), "loom")
    assert value == {"url": "x"}
    assert removed == '{\n  "a": 1, // one\n  "b": 2\n}\n'
    with pytest.raises(JsoncEditError):
        remove_nested_key('{"mcp": 1}', ("mcp", "servers"), "loom")
