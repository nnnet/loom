"""`loom install`: wire Loom into a local AI client's config (Claude Desktop,
Cursor, VS Code, Claude Code, Codex), plus the capture hooks, and the code hook of the
clients whose hook does not ship with a plugin (`server.cli.install_hooks`).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path
from typing import Any, cast

from server.cli import install_hooks
from server.cli._client import DEFAULT_BASE_URL, agent_mode, default_base_url, resolve_token
from server.cli._install_common import (
    INSTALL_CLIENTS,
    RecordSessions,
    has_json_comments,
    print_dry_run,
    resolve_install_path,
    write_loom_config,
)
from server.cli._paths import write_private
from server.cli.jsonc_edit import JsoncEditError, upsert_nested_key
from server.code.domain.clients import HOOK_CLIENTS, HOOK_INSTALL_CLIENTS
from server.code.domain.units import LARGE_REPLY_TOOLS
from server.identity.app.token_clients import (
    CODEX_TOKEN_ENV,
    CODING_CLIENTS,
    CODING_TOOLSET,
    codex_config_toml,
    codex_tool_tables,
    config_key,
    config_path_keys,
    mcp_entry,
)

# ============================================================
# `loom install` — wire Loom into a local AI client's config
# ============================================================

# The coding agents, which mount the `coding` toolset: the token mint's, and Copilot CLI.
_CODING_INSTALL_CLIENTS = CODING_CLIENTS | {"copilot"}


def _detect_installed_clients() -> list[str]:
    """Best-effort detection: a client counts as present if its config
    directory exists. Lets `loom install` (no --client) wire every editor the
    user actually has, in one pass, instead of one-at-a-time. Conservative — a
    missing dir just means "skip", never an error."""
    found: list[str] = []
    for client in INSTALL_CLIENTS:
        try:
            if client == "gemini":
                # Google Antigravity also creates ~/.gemini/, so the directory alone does
                # not mean Gemini CLI is installed: ask for its settings file or its binary.
                if resolve_install_path(client).exists() or shutil.which("gemini"):
                    found.append(client)
            elif resolve_install_path(client).parent.exists():
                found.append(client)
        except Exception:  # noqa: BLE001 — detection must never crash install
            continue
    return found


def _toolset_arg(value: str) -> str:
    """`--toolset`: a listing name, or a `+` union of curated rosters
    (`coding+tracker`); '' keeps the client's default."""
    from server.operations.toolsets import MCP_TOOLSETS, canonical_toolset, is_toolset

    v = canonical_toolset(value)
    if not v or is_toolset(v):
        return v
    raise argparse.ArgumentTypeError(
        f"{value!r} is not a toolset: one of {', '.join(MCP_TOOLSETS)} or a `+` union "
        "of curated rosters such as coding+tracker"
    )


def _install_mcp_url(server_url: str, toolset: str) -> str:
    """The MCP URL a client mounts: `<base>/mcp`, plus `?toolset=` when one is
    named (the toolset rides the URL so one deployment serves a
    chat client `core` and a coding client `coding`)."""
    mcp_url = server_url.rstrip("/") + "/mcp"
    if toolset:
        mcp_url += f"?toolset={toolset}"
    return mcp_url


def _shell_words(argv: list[str]) -> str:
    """Render argv as one copy-pasteable line: bare words stay bare, anything
    with a space or URL punctuation is double-quoted (works in sh, zsh, and
    PowerShell alike; shlex.join's single quotes do not)."""
    import re as _re

    def _word(a: str) -> str:
        if _re.fullmatch(r"[A-Za-z0-9_./:=+-]+", a):
            return a
        # A `${VAR}` reference is for the client to expand, not the shell:
        # single quotes keep it literal in sh, zsh and PowerShell.
        if "$" in a and "'" not in a:
            return "'" + a + "'"
        return '"' + a.replace('"', '\\"') + '"'

    return " ".join(_word(a) for a in argv)


# Claude Code expands `${VAR}` in an HTTP server's headers at launch, from its
# own environment including its settings.json `env` (verified on 2.1.283),
# which `_install_claude_code_capture` fills with LOOM_API_KEY. So the header it
# stores names the variable and the token never rides `claude mcp add`'s argv
# (visible in `ps`) or a printed command line.
_CLAUDE_CODE_TOKEN_ENV = "LOOM_API_KEY"
_CLAUDE_CODE_AUTH = "Bearer ${" + _CLAUDE_CODE_TOKEN_ENV + "}"


def _claude_mcp_add_argv(*, name: str, mcp_url: str) -> list[str]:
    """`claude mcp add` for a streamable-HTTP server at user scope — the form
    Claude Code stores in ~/.claude.json."""
    return [
        "claude",
        "mcp",
        "add",
        "--transport",
        "http",
        name,
        mcp_url,
        "-H",
        f"Authorization: {_CLAUDE_CODE_AUTH}",
        "-s",
        "user",
    ]


def _claude_code_project_block(*, name: str, mcp_url: str) -> dict[str, Any]:
    """The project-scoped alternative: a `.mcp.json` at the repo root, which
    Claude Code reads for every session started in that directory."""
    return {
        "mcpServers": {
            name: {
                "type": "http",
                "url": mcp_url,
                "headers": {"Authorization": _CLAUDE_CODE_AUTH},
            }
        }
    }


def _plugin_mounts_the_server(force: bool) -> bool:
    """With the loom plugin installed, Claude
    Code already mounts the server from the plugin's `.mcp.json`; a
    user-scope entry on top lists every tool twice and its copy carries no
    code scope. Skip it (and say why) unless --force."""
    from server.cli.doctor_client import claude_plugin_installed

    if force or not claude_plugin_installed(Path.home(), env=os.environ):
        return False
    print(
        "claude-code: the loom plugin is installed and mounts the server itself — not "
        "adding a user-scope entry (it would list every Loom tool twice). Pass --force "
        "to add it anyway."
    )
    return True


def _install_claude_code_mcp(
    *, server_url: str, name: str, dry_run: bool, toolset: str, force: bool = False
) -> bool:
    """Wire Claude Code's MCP entry the way Claude Code itself does it: run
    `claude mcp add … -s user` when the `claude` binary is on PATH, else print
    that exact command for the user to run; print the project `.mcp.json`
    alternative either way. Never writes ~/.claude/mcp.json — Claude Code does
    not read that file."""
    import json as _json
    import shutil
    import subprocess

    if _plugin_mounts_the_server(force):
        return True
    mcp_url = _install_mcp_url(server_url, toolset)
    argv = _claude_mcp_add_argv(name=name, mcp_url=mcp_url)
    line = _shell_words(argv)
    claude_bin = shutil.which("claude")
    ok = True
    if dry_run:
        print(f"would run: {line}")
    elif claude_bin:
        rc = subprocess.run(argv, check=False).returncode
        if rc == 0:
            print(f"✓ claude-code: registered {name} via `claude mcp add` (user scope)")
        else:
            print(
                f"ERROR (claude-code): `claude mcp add` exited {rc}; re-run it by hand:\n"
                f"    {line}",
                file=sys.stderr,
            )
            ok = False
    else:
        print("claude-code: `claude` is not on PATH — run this once Claude Code is installed:")
        print(f"    {line}")
    print("  or, per project, put this in <repo>/.mcp.json:")
    block = _claude_code_project_block(name=name, mcp_url=mcp_url)
    print("    " + _json.dumps(block, indent=2).replace("\n", "\n    "))
    print(
        f"  Claude Code reads the token from ${_CLAUDE_CODE_TOKEN_ENV} at launch "
        "(`loom install` writes it into the `env` of its settings.json)."
    )
    return ok


def _codex_mcp_add_argv(*, name: str, mcp_url: str) -> list[str]:
    """`codex mcp add` for a streamable-HTTP server — the form Codex stores as
    `[mcp_servers.<name>]` in ~/.codex/config.toml."""
    return [
        "codex",
        "mcp",
        "add",
        name,
        "--url",
        mcp_url,
        "--bearer-token-env-var",
        CODEX_TOKEN_ENV,
    ]


def _codex_config_path() -> Path:
    """The config.toml `codex mcp add` writes: under $CODEX_HOME, else ~/.codex."""
    return Path(os.environ.get("CODEX_HOME") or "~/.codex").expanduser() / "config.toml"


def _toml_table(doc: object, key: str) -> dict[str, Any]:
    value = doc.get(key) if isinstance(doc, dict) else None
    return value if isinstance(value, dict) else {}


def _indented(toml: str) -> str:
    """TOML text indented for the terminal, its blank rows left empty."""
    return "\n".join(f"    {row}" if row else "" for row in toml.strip("\n").splitlines())


def _add_codex_tool_limits(path: Path, name: str) -> None:
    """Append the `[mcp_servers.<name>.tools.<tool>]` output limits `path` lacks,
    leaving every byte already there as it was. A tool's table that is already there
    is the user's and stays. A file that cannot be read, parsed or written, or that
    holds no `[mcp_servers.<name>]` server with a `url` or `command`, is left alone,
    and the warning prints the tables to add by hand: the tables alone would make a
    server entry Codex refuses."""
    import tomllib

    try:
        text = path.read_bytes().decode("utf-8")
        server = _toml_table(_toml_table(tomllib.loads(text), "mcp_servers"), name)
        if not server.keys() & {"url", "command"}:
            raise ValueError(f"it holds no [mcp_servers.{name}] server")
        tools = _toml_table(server, "tools")
        missing = [tool for tool in LARGE_REPLY_TOOLS if tool not in tools]
        if not missing:
            return
        updated = text + ("" if text.endswith("\n") else "\n") + codex_tool_tables(name, missing)
        tomllib.loads(updated)  # the tables must not clash with how the file holds `tools`
        write_private(path, updated, newline="")
    except (OSError, ValueError) as e:  # ValueError: not UTF-8, not TOML, or no server
        print(
            f"WARNING (codex): {path} was not changed ({e}). Add these tables beside the "
            f"[mcp_servers.{name}] server, or Codex cuts a long Loom reply:\n"
            f"{_indented(codex_tool_tables(name))}",
            file=sys.stderr,
        )
        return
    print(f"✓ codex: output limits for {', '.join(missing)} added to {path}")


def _install_codex_mcp(*, server_url: str, name: str, dry_run: bool, toolset: str) -> bool:
    """Wire Codex's MCP entry the way Codex itself does it: run `codex mcp add
    <name> --url … --bearer-token-env-var LOOM_API_KEY` when the `codex` binary
    is on PATH, else print that exact command; print the config.toml form
    either way, and an export placeholder for the token Codex needs at launch.
    After `codex mcp add`, the only edit to config.toml is appending the tool output
    limits it lacks: `codex mcp add` takes no flag for them, so a printed command is
    followed by the tables to append."""
    import shutil
    import subprocess

    mcp_url = _install_mcp_url(server_url, toolset)
    argv = _codex_mcp_add_argv(name=name, mcp_url=mcp_url)
    line = _shell_words(argv)
    path = _codex_config_path()
    tables = _indented(codex_tool_tables(name))
    then_append = (
        f"  then append to {path} each of these tables it lacks, as `codex mcp add` "
        f"sets no output limit:\n{tables}"
    )
    ok = True
    if dry_run:
        print(f"would run: {line}")
        print(f"would append to {path} each of these tables it lacks:\n{tables}")
    elif shutil.which("codex"):
        rc = subprocess.run(argv, check=False).returncode
        if rc == 0:
            print(f"✓ codex: registered {name} via `codex mcp add` ({path})")
            _add_codex_tool_limits(path, name)
        else:
            print(
                f"ERROR (codex): `codex mcp add` exited {rc}; re-run it by hand:\n"
                f"    {line}\n{then_append}",
                file=sys.stderr,
            )
            ok = False
    else:
        print("codex: `codex` is not on PATH — run this once Codex is installed:")
        print(f"    {line}\n{then_append}")
    print(f"  or put this in {path}:")
    print(_indented(codex_config_toml(name=name, url=mcp_url)))
    print(f"  Codex reads the token from ${CODEX_TOKEN_ENV} at launch; add to your shell profile:")
    print(f'    export {CODEX_TOKEN_ENV}="<token>"')
    print("  Replace <token> with your Loom token before saving.")
    return ok


def _install_codex_capture(
    server_url: str, token: str, *, dry_run: bool, record_sessions: RecordSessions
) -> bool:
    """The Codex capture plugin (hooks + skills) reads its server URL and token from
    ~/.loom/config.json (`write_loom_config`), with `record_sessions` when the flag or the
    person answered it; then print the two plugin commands, since this CLI cannot run
    `codex plugin add` itself. False, after its ERROR line, when config.json cannot be read
    as a JSON object."""
    if not write_loom_config(
        server_url, token, label="codex capture", dry_run=dry_run, record_sessions=record_sessions
    ):
        return False
    print("  then install the capture plugin (hooks + skills):")
    print("    codex plugin marketplace add ClickHouse/loom")
    print("    codex plugin add loom@loom")
    return True


def _install_entry(client: str, url: str, token: str) -> dict[str, Any]:
    """The MCP entry `loom install` writes for `client`: the token mint's, Copilot CLI's
    own, and, for a client whose code hook it installs, an `X-Loom-Client` header naming
    the client, so the server attributes the client's MCP calls. No other writer adds
    that header, so `--remove` takes out only an entry that carries it."""
    if client == "copilot":
        entry: dict[str, Any] = {
            "type": "http",
            "url": url,
            "headers": {"Authorization": f"Bearer {token}"},
            "tools": ["*"],
        }
    else:
        entry = mcp_entry(client, url, token)
    if client in HOOK_INSTALL_CLIENTS:
        headers = cast(dict[str, str], entry["headers"])
        entry["headers"] = {**headers, "X-Loom-Client": client}
    return entry


def _print_jsonc_manual(
    client: str,
    path: Path,
    section: str,
    name: str,
    entry: dict[str, Any],
    reason: str,
) -> None:
    """The file stays as it was. The entry is what the user pastes by hand."""
    import json as _json

    preview = _install_entry(client, str(entry["url"]), "<token>")
    rendered = _json.dumps({name: preview}, indent=2)
    print(
        f"ERROR ({client}): {path} could not be merged ({reason}). The file was not changed.\n"
        f'Add this under "{section}" in that file:\n{rendered}\n'
        "Replace <token> with your Loom token before saving.",
        file=sys.stderr,
    )


def _install_jsonc(
    client: str,
    cfg_path: Path,
    sections: tuple[str, ...],
    name: str,
    entry: dict[str, Any],
    *,
    dry_run: bool,
) -> bool:
    """Merge the entry under `sections` (Zed's `context_servers`, OpenCode's
    `mcp.servers`) without a full rewrite, so the file's comments and trailing
    commas stay."""
    import json as _json

    preview = _install_entry(client, str(entry["url"]), "<token>") if dry_run else entry
    changes: dict[str, Any] = {name: preview}
    for key in reversed(sections):
        changes = {key: changes}
    section = ".".join(sections)
    if not cfg_path.exists():
        rendered = _json.dumps(changes, indent=2) + "\n"
        if dry_run:
            print_dry_run(cfg_path, changes)
            return True
        write_private(cfg_path, rendered, newline="")
        print(f"✓ {client}: wrote {name} → {cfg_path}")
        return True
    try:
        original = cfg_path.read_bytes().decode("utf-8")
    except (UnicodeDecodeError, OSError) as exc:
        _print_jsonc_manual(client, cfg_path, section, name, entry, f"could not read it ({exc})")
        return False
    try:
        rendered, changed = upsert_nested_key(original, sections, name, entry)
    except JsoncEditError as exc:
        _print_jsonc_manual(client, cfg_path, section, name, entry, exc.reason)
        return False
    if dry_run:
        if changed:
            print_dry_run(cfg_path, changes)
        else:
            print(f"unchanged: {cfg_path}")
        return True
    if not changed:
        print(f"✓ {client}: {name} already set → {cfg_path}")
        return True
    write_private(cfg_path, rendered, newline="")
    print(f"✓ {client}: wrote {name} → {cfg_path}")
    return True


def _install_one(
    client: str,
    *,
    token: str,
    server_url: str,
    name: str,
    dry_run: bool,
    toolset: str = "",
    force: bool = False,
) -> bool:
    """Splice the Loom MCP entry into ONE client's config — atomic merge (temp
    file + rename), never clobbers unrelated keys. Prints its own success/error
    line and returns True on success so the caller can aggregate across clients
    without one bad config aborting the rest. Claude Code has no such file; it
    goes through `claude mcp add`."""
    import json as _json

    # Coding agents default to the coding toolset, as the dashboard and the token setup give it.
    toolset = toolset or (CODING_TOOLSET if client in _CODING_INSTALL_CLIENTS else "")
    if client == "claude-code":
        return _install_claude_code_mcp(
            server_url=server_url,
            name=name,
            dry_run=dry_run,
            toolset=toolset,
            force=force,
        )
    if client == "codex":
        return _install_codex_mcp(
            server_url=server_url, name=name, dry_run=dry_run, toolset=toolset
        )
    section = config_key(client)
    cfg_path = resolve_install_path(client)
    mcp_url = _install_mcp_url(server_url, toolset)
    entry = _install_entry(client, mcp_url, token)
    if client in ("zed", "opencode"):
        return _install_jsonc(
            client, cfg_path, config_path_keys(client), name, entry, dry_run=dry_run
        )

    existing: dict[str, Any] = {}
    if cfg_path.exists():
        text = cfg_path.read_text(encoding="utf-8")
        try:
            existing = _json.loads(text)
            if not isinstance(existing, dict):
                print(
                    f"ERROR ({client}): {cfg_path} top level is not a JSON "
                    f"object; refusing to overwrite — inspect/delete it first.",
                    file=sys.stderr,
                )
                return False
        except _json.JSONDecodeError as e:
            if has_json_comments(text):
                # Rewriting would drop the comments, so write nothing and hand the entry over.
                print(
                    f"ERROR ({client}): {cfg_path} holds comments, which `loom install` "
                    f"cannot keep when it rewrites the file; nothing was written. Add this "
                    f"under {section!r} yourself (replace <token> with your Loom token):",
                    file=sys.stderr,
                )
                snippet = _json.dumps({name: _install_entry(client, mcp_url, "<token>")}, indent=2)
                print(snippet, file=sys.stderr)
                return False
            print(
                f"ERROR ({client}): {cfg_path} is not valid JSON ({e}); "
                f"fix or delete it and re-run.",
                file=sys.stderr,
            )
            return False

    section_map = existing.get(section)
    if not isinstance(section_map, dict):
        section_map = {}
    section_map[name] = entry
    existing[section] = section_map
    rendered = _json.dumps(existing, indent=2) + "\n"

    if dry_run:
        print_dry_run(cfg_path, {section: {name: _install_entry(client, mcp_url, "<token>")}})
        return True

    write_private(cfg_path, rendered)
    print(f"✓ {client}: wrote {name} → {cfg_path}")
    return True


def _install_claude_code_capture(
    server_url: str, token: str, *, dry_run: bool, record_sessions: bool | None = None
) -> bool:
    """Configure the Claude Code capture *plugin* (conversation hooks) by
    writing LOOM_BASE_URL + LOOM_API_KEY into Claude Code's settings.json `env`,
    which the plugin's hooks inherit. The MCP entry written above is the separate
    tools surface; this is what turns on background conversation capture. The
    plugin itself installs via `claude plugin install` (this CLI can't run it), so
    that's printed as the final step, with the complete endpoint as its
    `server_url`: the plugin's hooks follow that option, not LOOM_BASE_URL.
    namespace/org come from the token.

    No question is asked here: the plugin's `record_sessions` option asks at
    `claude plugin install`. An answer given as `--record-sessions` or
    `--no-record-sessions` goes into the printed install line, and into the `env` as
    LOOM_RECORD_SESSIONS, which the hooks read before the option, so it holds even if
    the printed line is changed."""
    import json as _json

    from server.cli.doctor_client import claude_dir, plugin_endpoint

    path = claude_dir(Path(os.path.expanduser("~")), os.environ) / "settings.json"
    existing: dict[str, Any] = {}
    if path.exists():
        try:
            with path.open("r", encoding="utf-8") as f:
                existing = _json.load(f)
            if not isinstance(existing, dict):
                print(
                    f"ERROR (claude-code capture): {path} top level is not a "
                    f"JSON object; skipping the plugin env config.",
                    file=sys.stderr,
                )
                return False
        except _json.JSONDecodeError as e:
            print(
                f"ERROR (claude-code capture): {path} is not valid JSON ({e}); "
                f"skipping the plugin env config.",
                file=sys.stderr,
            )
            return False

    env = existing.get("env")
    if not isinstance(env, dict):
        env = {}
    env["LOOM_BASE_URL"] = server_url.rstrip("/")
    env["LOOM_API_KEY"] = token
    shown = {"LOOM_BASE_URL": env["LOOM_BASE_URL"], "LOOM_API_KEY": "<token>"}
    configs = [f"server_url={plugin_endpoint(server_url)}"]
    if record_sessions is not None:
        word = "true" if record_sessions else "false"
        env["LOOM_RECORD_SESSIONS"] = shown["LOOM_RECORD_SESSIONS"] = word
        configs.append(f"record_sessions={word}")
    existing["env"] = env
    rendered = _json.dumps(existing, indent=2) + "\n"

    if dry_run:
        print_dry_run(path, {"env": shown})
    else:
        write_private(path, rendered)
        print(f"✓ claude-code capture: wrote {' + '.join(shown)} → {path} (env)")
    print("  then install the capture plugin (hooks):")
    print("    claude plugin marketplace add ClickHouse/loom")
    print("    claude plugin marketplace update loom")
    options = " ".join(f'--config "{c}"' for c in configs)
    print(f"    claude plugin install clickhouse-loom@loom {options}")
    return True


_INSTALL_HELP = (
    "Wire Loom into a local AI client's config. Writes the MCP server block "
    "into the client's config file (Claude Desktop, Cursor (Grok Build), VS Code, Gemini CLI, "
    "GitHub Copilot CLI, OpenCode and others), atomically, merging with anything already "
    "there; for Claude Code it runs (or prints) `claude mcp add` and for Codex `codex mcp "
    "add`. For Cursor (Grok Build), GitHub Copilot CLI, Gemini CLI and OpenCode it also "
    "installs the code hook (macOS and Linux; Node 18 or newer, except for OpenCode), which "
    "answers whole-file reads and one-file symbol searches from the code index. `--remove` "
    "takes out what it added. Restart the client afterwards."
)

# How to remove Loom from a client `loom install --remove` does not cover.
_REMOVE_BY_HAND = {
    "claude-code": "claude plugin uninstall clickhouse-loom@loom (the MCP entry: claude mcp "
    "remove {name} -s user)",
    "codex": "codex plugin remove loom@loom (the MCP entry: codex mcp remove {name})",
}


def _add_install_flags(p_install: argparse.ArgumentParser) -> None:
    """`loom install`'s flags (kept out of `main`, which is at its length
    baseline)."""
    p_install.add_argument(
        "--client",
        nargs="+",
        default=None,
        choices=list(INSTALL_CLIENTS),
        help="Which client(s) to wire (cursor is Cursor (Grok Build)). Omit to auto-detect "
        "and wire every supported client found on this machine.",
    )
    p_install.add_argument(
        "--hook",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="The code hook of cursor, copilot, gemini and opencode. A client named with "
        "--client gets it unless --no-hook; auto-detect asks on a terminal, and --hook "
        "installs it for every detected client without asking.",
    )
    p_install.add_argument(
        "--remove",
        action="store_true",
        help="Remove what `loom install --client <client>` added for cursor, copilot, gemini "
        "or opencode: the code hook entries, the MCP entry it wrote, the Cursor capture "
        "wrapper, and the code hook bundles no client uses. ~/.loom/config.json and "
        "~/.loom/token stay.",
    )
    p_install.add_argument(
        "--server-url",
        default=default_base_url(),
        help=f"Loom server URL (default LOOM_BASE_URL, else {DEFAULT_BASE_URL}).",
    )
    p_install.add_argument(
        "--token",
        default=None,
        help=(
            "JWT to embed in the client config. Defaults to LOOM_API_KEY, then "
            "~/.loom/token. Use `loom mint-token` to generate one."
        ),
    )
    p_install.add_argument(
        "--name",
        default="loom",
        help="Server name: the key under mcpServers (cursor) or servers (vscode), "
        "and the name `claude mcp add` / `codex mcp add` registers.",
    )
    p_install.add_argument(
        "--toolset",
        default="",
        type=_toolset_arg,
        help=(
            "MCP toolset the client lists, as `?toolset=` on the URL; when omitted, "
            f"`{CODING_TOOLSET}` for {', '.join(sorted(_CODING_INSTALL_CLIENTS))}, else the "
            "server default (LOOM_MCP_TOOLSET)."
        ),
    )
    p_install.add_argument(
        "--dry-run",
        action="store_true",
        help="Print what would be written without touching the file.",
    )
    p_install.add_argument(
        "--force",
        action="store_true",
        help="claude-code: add the user-scope MCP entry even when the loom plugin is "
        "installed (it mounts the server itself; both = every tool listed twice).",
    )
    p_install.add_argument(
        "--record-sessions",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Keep full session transcripts in a namespace that is yours alone "
        "(record_sessions). claude-code: set in the plugin's option and its settings env; "
        "codex: set in ~/.loom/config.json; cursor: installs the transcript capture hook "
        "when this run installs Cursor's code hook (named with --client, or chosen with "
        "--hook or a yes on auto-detect). "
        "Unset, Codex and Cursor ask on a terminal and Claude Code asks at `claude plugin "
        "install`.",
    )


def _cmd_install(args: argparse.Namespace) -> int:
    """Wire Loom into one, several, or all detected AI clients. With no
    --client, auto-detects every supported editor present and wires them in a
    single pass; a per-client failure is reported and does not abort the rest.
    """
    if getattr(args, "remove", False):
        return _cmd_remove(args)
    if agent_mode():
        # Any token installed here would become the hooks' LOOM_API_KEY and stand
        # in for the agent's own; its exchanged token lives minutes.
        print(
            "ERROR: not installing in agent mode: the plugin's hooks exchange this agent's "
            "workload token themselves, and an installed token would replace it. To install "
            "a person's token, unset LOOM_CLIENT_ID first.",
            file=sys.stderr,
        )
        return 2
    hook = getattr(args, "hook", None)
    waiting = [
        c
        for c in args.client or ()
        if c in HOOK_INSTALL_CLIENTS and not HOOK_CLIENTS[c].allow_verified
    ]
    if hook and waiting:
        for client in waiting:
            print(f"ERROR: {install_hooks.not_verified_line(client)}", file=sys.stderr)
        return 2
    token, _ = resolve_token(args.token)
    if not token:
        print(
            "ERROR: --token is required (or set LOOM_API_KEY, or save one to ~/.loom/token). "
            "Use `loom mint-token --subject you@example.com --org default "
            "--namespaces my-ns --roles writer` to generate one.",
            file=sys.stderr,
        )
        return 2

    clients = list(args.client) if args.client else _detect_installed_clients()
    if not clients:
        print(
            "No supported AI clients detected (looked for: "
            + ", ".join(INSTALL_CLIENTS)
            + "). Pass --client <name> to wire one explicitly.",
            file=sys.stderr,
        )
        return 5
    if not args.client:
        print("Auto-detected client(s): " + ", ".join(clients))

    mcp_failed = {
        c
        for c in clients
        if not _install_one(
            c,
            token=token,
            server_url=args.server_url,
            name=args.name,
            dry_run=args.dry_run,
            toolset=args.toolset,
            force=bool(getattr(args, "force", False)),
        )
    }
    # Claude Code also has a capture *plugin* (conversation hooks); wire its env
    # (LOOM_BASE_URL + LOOM_API_KEY) so background recording works, not just the tools.
    record_sessions = getattr(args, "record_sessions", None)
    if "claude-code" in clients:
        _install_claude_code_capture(
            args.server_url, token, dry_run=args.dry_run, record_sessions=record_sessions
        )
    chosen = install_hooks.chosen_clients(
        clients, named=bool(args.client), hook=hook, dry_run=args.dry_run
    )
    # Cursor's capture is an entry in its hooks.json, which only a run that installs its
    # hook writes or removes; on Windows neither installs.
    if (
        record_sessions is not None
        and "cursor" in clients
        and "cursor" not in chosen
        and sys.platform != "win32"
        and record_sessions != install_hooks.cursor_capture_installed()
    ):
        print(
            "cursor: transcript capture installs with Cursor's code hook: "
            "loom install --client cursor --record-sessions"
            if record_sessions
            else "cursor: transcript capture stays on; a run that installs Cursor's code hook "
            "takes it out: loom install --client cursor --no-record-sessions"
        )
    # Codex's capture, and Cursor's when its hooks are installed, take one answer a run.
    sessions = RecordSessions(record_sessions, [c for c in clients if c != "cursor" or c in chosen])
    # Codex's capture plugin reads ~/.loom/config.json, as the code hook does: a run writes
    # the file once.
    config = (
        _install_codex_capture(
            args.server_url, token, dry_run=args.dry_run, record_sessions=sessions
        )
        if "codex" in clients
        else None
    )
    hook_failed = set(
        install_hooks.install_hooks(
            clients,
            chosen,
            server_url=args.server_url,
            token=token,
            dry_run=args.dry_run,
            record_sessions=sessions,
            config=config,
        )
    )
    return _install_summary(
        clients, mcp_failed, hook_failed, server_url=args.server_url, dry_run=args.dry_run
    )


def _install_summary(
    clients: list[str],
    mcp_failed: set[str],
    hook_failed: set[str],
    *,
    server_url: str,
    dry_run: bool,
) -> int:
    """The closing lines: the restart reminder when a client's MCP entry was written, even
    with its code hook failed, and `installed: …; failed: …` with exit 1 when a client's
    MCP entry or code hook failed."""
    if not dry_run and len(mcp_failed) < len(clients):
        print(f"\nRestart the affected client(s) to load Loom (server: {server_url}/mcp).")
    failed = mcp_failed | hook_failed
    if not failed:
        return 0
    installed = [c for c in clients if c not in failed]
    print(
        f"\ninstalled: {', '.join(installed) or 'none'}; "
        f"failed: {', '.join(c for c in clients if c in failed)}",
        file=sys.stderr,
    )
    return 1


def _cmd_remove(args: argparse.Namespace) -> int:
    """`loom install --remove --client <client>…`: only for the clients whose code hook
    `loom install` installs; every other client is removed with its own command."""
    if not args.client:
        print(
            "ERROR: --remove needs --client with one or more of: "
            + ", ".join(HOOK_INSTALL_CLIENTS),
            file=sys.stderr,
        )
        return 2
    others = [c for c in args.client if c not in HOOK_INSTALL_CLIENTS]
    for client in others:
        how = _REMOVE_BY_HAND.get(client, "").format(name=args.name) or (
            f"delete '{args.name}' from {resolve_install_path(client)} by hand"
        )
        print(
            f"ERROR: {client}: `loom install --remove` removes only what it installs for "
            f"{', '.join(HOOK_INSTALL_CLIENTS)}; remove Loom from {client} with: {how}",
            file=sys.stderr,
        )
    if others:
        return 2
    return install_hooks.remove_hooks(args.client, name=args.name, dry_run=args.dry_run)
