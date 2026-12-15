"""`loom doctor --client` reports the code hook `loom install` installed in each client
(`hook_state`) and what the hook does in the current checkout
(`bin/loom-code-check.mjs`), in a temporary home with a fake `node` that answers
`--version` and prints the check's JSON from the environment. The check's own grades are
the plugin's `tests/code-check.test.mjs`."""

from __future__ import annotations

import dataclasses
import json
import os
import shutil
import sys
import tomllib
from pathlib import Path

import pytest

import server.cli.doctor_client as dc
import server.cli.install_hooks as hooks
from server.cli._install_common import RecordSessions
from server.code.domain.clients import ALLOW_UNVERIFIED, HOOK_CLIENTS
from server.code.domain.units import LARGE_REPLY_TOOLS

pytestmark = pytest.mark.skipif(shutil.which("sh") is None, reason="needs a POSIX sh")

REAL_NODE = shutil.which("node")
ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / "integrations" / "claude-code-plugin"

FAKE_NODE = """#!/bin/sh
case "$1" in
  --version) echo "${FAKE_NODE_VERSION:-v20.11.1}" ;;
  *)
    [ -z "${FAKE_SLEEP-}" ] || exec "$FAKE_SLEEP" 30
    printf '%s\\n' "${FAKE_CHECK-}"
    [ -z "${FAKE_STDERR-}" ] || printf '%s\\n\\n' "$FAKE_STDERR" >&2
    ;;
esac
"""
CHECKOUT = {"name": "checkout", "grade": "PASS", "detail": "/w: x/y branch main in o/code-x"}


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for name in ("XDG_CONFIG_HOME", "OPENCODE_CONFIG_DIR", "COPILOT_HOME", "CLAUDE_CONFIG_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setitem(dc._CLAUDE_MANAGED_DIRS, sys.platform, tmp_path / "managed")
    monkeypatch.setitem(dc._CLAUDE_MDM_DIRS, sys.platform, tmp_path / "mdm")
    node = tmp_path / "bin" / "node"
    node.parent.mkdir()
    node.write_text(FAKE_NODE)
    node.chmod(0o755)
    which = shutil.which
    monkeypatch.setattr(
        hooks.shutil,
        "which",
        lambda name, path=None, **kw: str(node) if name == "node" else which(name, path=path),
    )
    monkeypatch.setattr(sys.stdin, "isatty", lambda: False, raising=False)
    return home


def _node(home: Path) -> str:
    return str(home.parent / "bin" / "node")


def _install(*clients: str) -> None:
    failed = hooks.install_hooks(
        clients,
        clients,
        server_url="https://loom.test",
        token="e30.e30.sig",
        dry_run=False,
        record_sessions=RecordSessions(None, clients),
    )
    assert failed == []


def _checks(home: Path, **env: str) -> dict[str, tuple[str, str]]:
    base = {"HOME": str(home), "PATH": str(home.parent / "bin")}
    lines = dc.code_hook_checks(home, {**base, **env}, home)
    return {name: (grade, detail) for name, grade, detail in lines}


def _mcp(path: Path, headers: dict[str, str]) -> None:
    """A `loom` entry under `mcpServers` with `headers`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    entry = {"url": "https://loom.test/mcp", "headers": headers}
    path.write_text(json.dumps({"mcpServers": {"loom": entry}}))


# ---- one line per client -----------------------------------------------------------


def test_an_installed_hook_passes_naming_its_files_node_and_checked_versions(home: Path) -> None:
    _install("copilot", "gemini", "opencode")
    version = hooks.bundle_version()
    bundle = home / ".loom" / "code-hook" / version
    for client in ("copilot", "gemini", "opencode"):
        state = hooks.hook_state(client)
        assert state.bundle == bundle and state.version == version
        assert state.node == ("" if client == "opencode" else _node(home))
        assert state.problems == ()
    lines = _checks(home, FAKE_CHECK=json.dumps({"checks": [CHECKOUT]}))
    assert lines["client:code-hook:gemini"] == (
        "PASS",
        f"~/.gemini/settings.json → ~/.loom/code-hook/{version} (node v20.11.1 at "
        f"{_node(home)}; experimental, checked with Gemini CLI 0.73.0)",
    )
    assert lines["client:code-hook:copilot"][1].endswith(
        "checked with GitHub Copilot CLI 1.0.125; view, grep and rg are observed, never refused)"
    )
    assert lines["client:code-hook:opencode"][1] == (
        f"~/.config/opencode/plugins/loom-code-hook/server.js → ~/.loom/code-hook/{version} "
        "(in OpenCode's process; experimental, checked with OpenCode 2.5.1)"
    )
    assert "client:code-hook:cursor" not in lines


def test_a_missing_node_or_bundle_fails_and_an_old_node_fails(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install("copilot", "gemini")
    Path(_node(home)).rename(home.parent / "bin" / "gone")
    lines = _checks(home)
    assert lines["client:code-hook:copilot"][0] == "FAIL"
    assert lines["client:code-hook:copilot"][1] == (
        f"the Node it runs, {_node(home)}, is gone, so GitHub Copilot CLI runs no code hook. "
        "Fix: `loom install --client copilot`."
    )
    (home.parent / "bin" / "gone").rename(_node(home))
    shutil.rmtree(home / ".loom" / "code-hook")
    grade, detail = _checks(home)["client:code-hook:gemini"]
    assert grade == "FAIL" and "its bundle file ~/.loom/code-hook/" in detail
    assert detail.endswith(
        "is gone, so Gemini CLI runs no code hook. Fix: `loom install --client gemini`."
    )
    _install("gemini")
    monkeypatch.setenv("FAKE_NODE_VERSION", "v16.20.0")
    grade, detail = _checks(home)["client:code-hook:gemini"]
    assert grade == "FAIL" and f"{_node(home)}, is v16.20.0, and the hook needs Node 18+" in detail


def test_a_bundle_older_than_this_loom_warns(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _install("gemini")
    installed = hooks.bundle_version()
    monkeypatch.setattr(dc, "bundle_version", lambda: "9.9.9")
    grade, detail = _checks(home)["client:code-hook:gemini"]
    assert grade == "WARN"
    assert detail.endswith(
        f"; its bundle {installed} is older than this loom's 9.9.9. "
        "Fix: `loom install --client gemini` again."
    )


def test_an_mcp_entry_install_wrote_without_its_hook_warns_and_no_entry_says_nothing(
    home: Path,
) -> None:
    assert not [n for n in _checks(home) if n != "client:code-hook:checkout"]
    _mcp(home / ".copilot" / "mcp-config.json", {"X-Loom-Client": "copilot"})
    _mcp(home / ".cursor" / "mcp.json", {"X-Loom-Client": "cursor"})
    _mcp(home / ".gemini" / "settings.json", {"Authorization": "Bearer x"})
    lines = _checks(home)
    assert lines["client:code-hook:copilot"] == (
        "WARN",
        "not installed; GitHub Copilot CLI agents are not steered to the index. "
        "Fix: `loom install --client copilot`.",
    )
    assert lines["client:code-hook:cursor"] == (
        "WARN",
        "not installed; Cursor (Grok Build) agents are not steered to the index. "
        "Fix: `loom install --client cursor`.",
    )
    assert "client:code-hook:gemini" not in lines, "an entry without the header is not ours"


def test_an_mcp_entry_without_the_hook_of_a_client_whose_allow_output_waits_passes(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`loom install` puts no hook in a client whose allow output no recorded session
    confirms: its fix would change nothing."""
    table = dict(HOOK_CLIENTS)
    table["cursor"] = dataclasses.replace(table["cursor"], allow_verified=False)
    monkeypatch.setattr(dc, "HOOK_CLIENTS", table)
    _mcp(home / ".cursor" / "mcp.json", {"X-Loom-Client": "cursor"})
    assert _checks(home)["client:code-hook:cursor"] == (
        "PASS",
        "not installed; Cursor (Grok Build) agents are not steered to the index "
        f"({ALLOW_UNVERIFIED}).",
    )


def test_on_windows_an_mcp_entry_without_its_hook_passes(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On Windows `loom install` writes the entry and no hook: its fix would change nothing."""
    monkeypatch.setattr(dc, "WINDOWS", True)
    _mcp(home / ".copilot" / "mcp-config.json", {"X-Loom-Client": "copilot"})
    assert _checks(home)["client:code-hook:copilot"] == (
        "PASS",
        "not installed; GitHub Copilot CLI agents are not steered to the index (the code hook "
        "supports macOS and Linux in this build).",
    )


def test_an_opencode_entry_in_jsonc_is_read(home: Path) -> None:
    config = home / ".config" / "opencode" / "opencode.jsonc"
    config.parent.mkdir(parents=True)
    config.write_text(
        '{\n  // mine\n  "mcp": {"servers": {"loom": {"type": "remote", "url": "u",'
        ' "headers": {"X-Loom-Client": "opencode"},},},},\n}\n'
    )
    assert hooks.wrote_mcp_entry("opencode")
    assert _checks(home)["client:code-hook:opencode"][0] == "WARN"


# ---- the current checkout ----------------------------------------------------------


def test_the_checkout_lines_come_from_the_installed_bundle_check(home: Path) -> None:
    """A machine may hold several copies of the hook, each with its own settings and saved
    state: the checkout line names the one whose view the lines give."""
    _install("gemini")
    checks = [
        CHECKOUT,
        {"name": "base", "grade": "WARN", "detail": "unknown: every read and search here runs"},
        {"name": "local-files", "grade": "PASS", "detail": "2 file(s) differ"},
        {"name": "principal", "grade": "PASS", "detail": "the hook asks and records as dev"},
        {"name": "reporting", "grade": "PASS", "detail": "off by LOOM_SHUNT_REPORT"},
    ]
    lines = dc.code_hook_checks(
        home,
        {"HOME": str(home), "PATH": "", "FAKE_CHECK": json.dumps({"checks": checks})},
        home,
    )
    copy = f" (checked with ~/.loom/code-hook/{hooks.bundle_version()})"
    assert lines[1:] == [
        (f"client:code-hook:{c['name']}", c["grade"], c["detail"] + (copy if c is CHECKOUT else ""))
        for c in checks
    ]


def test_an_opencode_only_hook_runs_its_bundle_check_with_the_node_on_path(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """OpenCode loads the bundle in its own process, so its hook names no Node: the
    Node 18+ on PATH runs the bundle's check."""
    _install("opencode")
    assert hooks.hook_state("opencode").node == ""
    lines = _checks(home, FAKE_CHECK=json.dumps({"checks": [CHECKOUT]}))
    assert lines["client:code-hook:checkout"] == (
        "PASS",
        f"{CHECKOUT['detail']} (checked with ~/.loom/code-hook/{hooks.bundle_version()})",
    )
    monkeypatch.setenv("FAKE_NODE_VERSION", "v16.20.0")
    assert _checks(home)["client:code-hook:checkout"][1].startswith("skipped: needs Node 18+")


def test_a_check_that_prints_no_json_is_one_warn_naming_its_error(home: Path) -> None:
    _install("gemini")
    grade, detail = _checks(home, FAKE_CHECK="")["client:code-hook:checkout"]
    assert grade == "WARN"
    assert detail.startswith("could not run ") and "loom-code-check.mjs: Expecting value" in detail
    grade, detail = _checks(home, FAKE_CHECK="", FAKE_STDERR="Error: cannot find module 'x'")[
        "client:code-hook:checkout"
    ]
    assert grade == "WARN"
    assert detail.endswith(
        "loom-code-check.mjs: Error: cannot find module 'x' (checked with "
        f"~/.loom/code-hook/{hooks.bundle_version()})"
    )


def test_a_check_that_hangs_is_one_warn(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the check hangs: the Node still answers `--version`, so the hook's line passes
    and the checkout line names the timeout."""
    _install("gemini")
    monkeypatch.setattr(dc, "CODE_CHECK_TIMEOUT_S", 0.5)
    lines = _checks(home, FAKE_SLEEP=shutil.which("sleep") or "sleep")
    assert lines["client:code-hook:gemini"][0] == "PASS"
    grade, detail = lines["client:code-hook:checkout"]
    assert grade == "WARN"
    assert detail.startswith("could not run ")
    assert detail.endswith(
        f"timed out after 0.5 seconds (checked with ~/.loom/code-hook/{hooks.bundle_version()})"
    )


def test_without_a_hook_or_without_node_the_checkout_is_skipped_once(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    skipped = (
        "WARN",
        "skipped: needs Node 18+ and the code hook (`loom install --client <client>`) or the "
        "Loom plugin",
    )
    assert _checks(home) == {"client:code-hook:checkout": skipped}
    _install_claude_plugin(home, PLUGIN)
    monkeypatch.setattr(hooks.shutil, "which", lambda name, path=None, **kw: None)
    assert _checks(home) == {"client:code-hook:checkout": skipped}


def _install_claude_plugin(home: Path, root: Path) -> None:
    record = {
        "version": 2,
        "plugins": {"clickhouse-loom@loom": [{"scope": "user", "installPath": str(root)}]},
    }
    (home / ".claude" / "plugins").mkdir(parents=True)
    (home / ".claude" / "plugins" / "installed_plugins.json").write_text(json.dumps(record))


def test_a_plugin_older_than_the_check_is_named_with_its_update(home: Path) -> None:
    """A plugin that predates `bin/loom-code-check.mjs`, as after `loom` is upgraded
    before the plugin, is named: the generic skip would send its owner to install what
    they have."""
    codex = home / ".codex" / "plugins" / "cache" / "loom" / "loom" / "1.2.300"
    (codex / "bin").mkdir(parents=True)
    (home / ".codex" / "config.toml").write_text('[plugins."loom@loom"]\nenabled = true\n')
    assert _checks(home)["client:code-hook:checkout"] == (
        "WARN",
        "skipped: the Loom plugin at ~/.codex/plugins/cache/loom/loom/1.2.300 is older than "
        "this check. Fix: `codex plugin marketplace upgrade loom`.",
    )
    (home / "plugin" / "bin").mkdir(parents=True)
    _install_claude_plugin(home, home / "plugin")
    assert _checks(home)["client:code-hook:checkout"] == (
        "WARN",
        "skipped: the Loom plugin at ~/plugin is older than this check. "
        "Fix: `claude plugin update clickhouse-loom@loom`.",
    )


def test_the_claude_code_plugin_runs_the_check_with_the_node_on_path(home: Path) -> None:
    root = home / "plugin"
    (root / "bin").mkdir(parents=True)
    (root / "bin" / "loom-code-check.mjs").write_text("")
    _install_claude_plugin(home, root)
    lines = _checks(home, FAKE_CHECK=json.dumps({"checks": [CHECKOUT]}))
    assert lines == {
        "client:code-hook:checkout": ("PASS", f"{CHECKOUT['detail']} (checked with ~/plugin)")
    }


@pytest.mark.skipif(REAL_NODE is None, reason="needs node")
def test_the_real_check_answers_the_doctor(
    home: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The plugin's own script, run as the doctor runs it: outside a checkout, with no
    token, its lines map onto the doctor's."""
    monkeypatch.setattr(
        hooks.shutil, "which", lambda name, path=None, **kw: REAL_NODE if name == "node" else None
    )
    _install_claude_plugin(home, PLUGIN)
    outside = tmp_path / "outside"
    outside.mkdir()
    env = {"HOME": str(home), "TMPDIR": str(tmp_path), "PATH": os.environ.get("PATH", "")}
    lines = dc.code_hook_checks(home, env, outside)
    assert lines == [
        (
            "client:code-hook:checkout",
            "PASS",
            f"not inside a git checkout: the hook judges nothing here (checked with {PLUGIN})",
        ),
        ("client:code-hook:reporting", "PASS", "on: nothing waits to be posted"),
    ]


# ---- stranded jobs and Codex output limits ----------------------------------------


def test_a_code_events_job_is_no_stranded_capture(tmp_path: Path) -> None:
    """A code hook events job names only claims, which the idle sweep posts once they are
    ten minutes old; the job file itself stays up to seven days. The `reporting` line
    counts the events that wait."""
    for name in ("loom-code-events-job-1799999000000-1.json", "loom-flush-1799999000000-2.json"):
        (tmp_path / name).write_text("{}")
    name, grade, detail = dc.flush_check(tmp_path, now=1_800_000_000.0)
    assert (name, grade) == ("client:flush", "WARN")
    assert detail.startswith("1 capture job(s)") and "code-events" not in detail


def test_a_codex_entry_without_output_limits_warns(tmp_path: Path) -> None:
    entry = '[mcp_servers.loom]\nurl = "https://loom.test/mcp?toolset=coding"\n'
    *present, last = LARGE_REPLY_TOOLS
    tables = "".join(
        f"\n[mcp_servers.loom.tools.{t}]\noutput_token_limit = 25000\n" for t in present
    )

    def limits(toml: str) -> list[str]:
        return [
            d for _, _, d in dc.codex_limits_check(list(tomllib.loads(toml)["mcp_servers"].items()))
        ]

    (detail,) = limits(entry + tables)
    assert detail.startswith(
        f"[mcp_servers.loom] in ~/.codex/config.toml sets no output_token_limit for {last},"
    )
    assert "Fix: `loom install --client codex` again, or add a [mcp_servers.loom.tools." in detail
    own = entry + tables + f"\n[mcp_servers.loom.tools.{last}]\nenabled = true\n"
    assert limits(own) == [], "a table there is the user's"
    (detail,) = limits('[mcp_servers.myloom]\nurl = "https://loom.test/mcp"\n')
    assert "Fix: `loom install --client codex --name myloom` again" in detail, (
        "install's --name defaults to loom: the fix names the entry"
    )
    home = tmp_path
    (home / ".codex").mkdir()
    config = home / ".codex" / "config.toml"

    def warned(toml: str) -> bool:
        config.write_text(toml)
        lines = dc.codex_checks(home, "https://loom.test", env={})
        return "client:codex:mcp-limits" in [n for n, _, _ in lines]

    assert warned(entry)
    assert not warned(entry.replace("loom.test", "elsewhere.test")), "another server's entry"
    assert not warned(entry + "enabled = false\n"), "Codex does not start it"
