"""The code hook of the clients whose hook ships with no Loom plugin (`HOOK_INSTALL_CLIENTS`:
Cursor (Grok Build), GitHub Copilot CLI, Gemini CLI, OpenCode), for `loom install`.

Install copies the bundle the server package ships (`integrations/code-hook/`) to
~/.loom/code-hook/<version>/, writes url + token to ~/.loom/config.json, which the hook
reads, and points the client's hook configuration at the bundle: entries merged into
Cursor's ~/.cursor/hooks.json and Gemini CLI's ~/.gemini/settings.json, a file of its own
in Copilot CLI's hooks directory, a plugin directory of its own in OpenCode's. `--remove`
takes out those entries, the MCP entry install wrote, Cursor's capture wrapper, and the
bundle versions no client names any more.

An entry is Loom's when it names a path under ~/.loom/code-hook/<version>/ (`_OURS`):
install replaces such entries, which moves them to the new version, and removal deletes
exactly those; no other entry is read or rewritten. The entries are shell command lines
with a resolved Node path, so the hook installs on macOS and Linux only.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from server.cli._client import jwt_claims
from server.cli._install_common import (
    RecordSessions,
    has_json_comments,
    opencode_config_dir,
    resolve_install_path,
    write_loom_config,
)
from server.cli._paths import write_private
from server.cli.jsonc_edit import JsoncEditError, load_object, remove_nested_key
from server.code.domain.clients import (
    ALLOW_UNVERIFIED,
    HOOK_CLIENTS,
    HOOK_INSTALL_CLIENTS,
    PLUGIN_HOOK_CLIENTS,
    listed,
)
from server.core.paths import SHIPPED_ROOT
from server.identity.app.token_clients import config_path_keys

BUNDLE = SHIPPED_ROOT / "integrations" / "code-hook"
MIN_NODE = (18, 0, 0)
# not a setting: how long `node --version` and the Cursor self-test may take
NODE_TIMEOUT_S = 5
HOOK_TIMEOUT_S = 5  # not a setting: above the hook's own HOOK_DEADLINE_MS (lib/code-contract.mjs)
CAPTURE_TIMEOUT_S = 150  # not a setting: above the capture's 120 s LOOM_INGEST_TIMEOUT
# Windows gets no hook: its entries are shell command lines (chosen_clients).
HOOK_PLATFORM_NOTE = "the code hook supports macOS and Linux in this build"

_SHUNT = "hooks/loom-code-shunt.mjs"
_WRAPPER = "cursor/loom-session-hook.sh"
_OPENCODE_PLUGIN = "opencode/plugin.mjs"
# A path into an installed bundle; the group is the bundle version.
_IN_BUNDLE = r"/\.loom/code-hook/([0-9A-Za-z.+-]+)/"
_OURS = re.compile(
    _IN_BUNDLE + r"(?:hooks/loom-code-shunt\.mjs|cursor/loom-session-hook\.sh|opencode/plugin\.mjs)"
)
# Cursor's capture wrapper in an installed bundle: of Loom's entries, transcript capture's.
_CAPTURE = re.compile(_IN_BUNDLE + re.escape(_WRAPPER))
_VERSION = re.compile(r"[0-9A-Za-z][0-9A-Za-z.+-]*")
# Each client's pre-tool and session-end events, as its hook configuration names them.
_EVENTS = {
    "cursor": ("preToolUse", "sessionEnd"),
    "copilot": ("preToolUse", "sessionEnd"),
    "gemini": ("BeforeTool", "SessionEnd"),
    "opencode": ("execute.before", ""),
}
# The matcher alternative for a call of the Loom tool a hook answer named, in each client's
# MCP tool naming (Cursor `MCP:<tool>`, Gemini CLI `mcp_<server>_<tool>`); OpenCode's plugin
# sees every call.
_TOOL_CALL = {
    "cursor": "MCP:.*loom_code_(symbol|callers)",
    "copilot": ".*loom_code_(symbol|callers)",
    "gemini": "mcp_.*_loom_code_(symbol|callers)",
}
# What the Cursor self-test reads the expected output with: the installed bundle's own
# allow literal, never a copy of it.
_READ_CURSOR_ALLOW = (
    "const m = await import(process.argv[1]); process.stdout.write(m.ALLOW_BY_CLIENT.cursor)"
)
# The adapter tests' Cursor `Shell` payload
# (integrations/claude-code-plugin/tests/fixtures/hook-payloads/cursor/shell.json), with
# the fields a recorded Grok Build 3.34.14 session sent, running `true`, which reads
# nothing: the hook lets it run without judging it. The directory is filled in per run.
_CURSOR_SELFTEST_PAYLOAD: dict[str, Any] = {
    "conversation_id": "loom-install-self-test",
    "session_id": "loom-install-self-test",
    "generation_id": "loom-install-self-test",
    "model": "auto",
    "hook_event_name": "preToolUse",
    "cursor_version": "3.34.14",
    "workspace_roots": [],
    "user_email": None,
    "transcript_path": None,
    "tool_name": "Shell",
    "tool_input": {"command": "true", "cwd": "", "timeout": 30000},
    "tool_use_id": "loom-install-self-test",
    "parent_tool_call_id": None,
    "parent_agent_id": None,
    "cwd": "",
}


class HookInstallError(Exception):
    """One client's hook was not installed or removed; the message is printed as
    `ERROR (<client>): …`, never as a traceback."""


# ---- where things live -------------------------------------------------------------


def bundles_dir() -> Path:
    return Path(os.path.expanduser("~/.loom/code-hook"))


def hook_config(client: str) -> Path:
    """The file that holds the client's hook entries: Cursor's user hooks.json beside its
    mcp.json, a file Loom owns in Copilot CLI's hooks directory, Gemini CLI's
    settings.json, and the entry of the OpenCode plugin directory Loom owns."""
    if client == "cursor":
        return resolve_install_path("cursor").with_name("hooks.json")
    if client == "copilot":
        return resolve_install_path("copilot").parent / "hooks" / "loom-code-hook.json"
    if client == "gemini":
        return resolve_install_path("gemini")
    return opencode_config_dir() / "plugins" / "loom-code-hook" / "server.js"


def tilde(path: Path) -> str:
    """`path` with the home directory written as `~`, as `loom install` and `loom doctor`
    show it."""
    home = os.path.expanduser("~")
    text = str(path)
    return "~" + text[len(home) :] if text.startswith(home + os.sep) else text


def _sq(value: str) -> str:
    """`value` as one single-quoted shell word."""
    return "'" + value.replace("'", "'\\''") + "'"


# ---- Node and the bundle -----------------------------------------------------------


def node_version(node: str) -> str:
    """What `node --version` prints ("v20.11.1"), "" when it does not run."""
    try:
        return subprocess.run(
            [node, "--version"],
            capture_output=True,
            text=True,
            timeout=NODE_TIMEOUT_S,
            check=False,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def supported_node(version: str) -> bool:
    """Whether `version` (`node --version`) is Node 18 or newer."""
    parts = re.fullmatch(r"v(\d+)\.(\d+)\.(\d+)", version)
    return parts is not None and tuple(map(int, parts.groups())) >= MIN_NODE


def resolve_node() -> tuple[str, str]:
    """(the absolute path of the `node` on PATH, its version), when it is Node 18 or newer."""
    node = shutil.which("node")
    found = "none"
    if node:
        version = node_version(node)
        if supported_node(version):
            return os.path.abspath(node), version
        found = f"{version or 'no version'} at {node}"
    raise HookInstallError(
        f"the code hook needs Node 18 or newer on PATH (found: {found}), so it was not installed"
    )


def bundle_version() -> str:
    """The shipped bundle's version, from its code-hook.json."""
    try:
        version = json.loads((BUNDLE / "code-hook.json").read_text(encoding="utf-8"))["version"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise HookInstallError(
            "this loom has no code-hook bundle (integrations/code-hook); reinstall loom"
        ) from e
    if not isinstance(version, str) or not _VERSION.fullmatch(version):
        raise HookInstallError(f"the code-hook bundle names no usable version ({version!r})")
    return version


def install_bundle(*, dry_run: bool) -> tuple[Path, bool]:
    """(~/.loom/code-hook/<version>/, whether it was written): the shipped bundle copied
    there unless an identical copy is. The copy is built beside it and renamed into place,
    so no hook runs a half-copied bundle; a different copy under the same version (a
    development build) is replaced whole, Cursor's capture wrapper kept."""
    version = bundle_version()
    target = bundles_dir() / version
    names = [p.relative_to(BUNDLE) for p in BUNDLE.rglob("*") if p.is_file()]
    if all(
        (target / n).is_file() and (target / n).read_bytes() == (BUNDLE / n).read_bytes()
        for n in names
    ):
        return target, False
    if dry_run:
        print(f"would copy the code hook bundle {version} to {tilde(target)}")
        return target, True
    try:
        # ~/.loom also holds the token and config.json: a directory this creates is 0700.
        bundles_dir().parent.mkdir(mode=0o700, exist_ok=True)
        target.parent.mkdir(exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=f".{version}.", dir=target.parent))
        try:
            shutil.copytree(BUNDLE, staging, dirs_exist_ok=True)
            for script in staging.rglob("*.sh"):
                script.chmod(0o755)
            if (target / _WRAPPER).is_file():
                shutil.copy2(target / _WRAPPER, staging / _WRAPPER)
            if target.exists():
                old = target.rename(target.with_name(f"{staging.name}.old"))
                staging.rename(target)
                shutil.rmtree(old)
            else:
                staging.rename(target)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    except OSError as e:
        raise HookInstallError(f"could not copy the code hook bundle to {target}: {e}") from e
    return target, True


def prune_bundles(*, keep: str = "") -> None:
    """Remove each installed bundle version but `keep` that no client's hook configuration
    names. A configuration that cannot be read may name any of them, so then none goes."""
    root = bundles_dir()
    if not root.is_dir():
        return
    named = {keep}
    for client in HOOK_INSTALL_CLIENTS:
        try:
            named.update(_OURS.findall(_read(hook_config(client))))
        except HookInstallError as e:
            print(f"code-hook bundles kept: {e}")
            return
    for version in sorted(root.iterdir()):
        if version.name.startswith(".") or not version.is_dir() or version.name in named:
            continue
        try:
            shutil.rmtree(version)
        except OSError as e:
            print(f"could not remove code-hook bundle {version.name} ({e})", file=sys.stderr)
            continue
        print(f"✓ removed code-hook bundle {version.name} (no client names it)")


# ---- hook entries ------------------------------------------------------------------


def _matcher(client: str) -> str:
    hook = HOOK_CLIENTS[client]
    return "|".join((*hook.judged_tools, *hook.observed_tools, _TOOL_CALL[client]))


def _entries(client: str, node: str, bundle: Path) -> dict[str, list[dict[str, Any]]]:
    """The hook entries `loom install` writes for `client`, by event. Every client starts
    the entry as `PreToolUse <client>` / `SessionEnd <client>`, whatever it calls the event:
    the hook reads the client after an event word only."""
    pre, end = _EVENTS[client]

    def run(event: str) -> str:
        return f"{_sq(node)} {_sq(str(bundle / _SHUNT))} {event} {client}"

    if client == "cursor":
        return {
            pre: [
                {
                    "command": run("PreToolUse"),
                    "matcher": _matcher(client),
                    "timeout": HOOK_TIMEOUT_S,
                }
            ],
            end: [{"command": run("SessionEnd"), "timeout": HOOK_TIMEOUT_S}],
        }
    if client == "copilot":
        # `|| true`: Copilot CLI denies the call on any non-zero exit, a Node that cannot
        # start included.
        return {
            pre: [
                {
                    "type": "command",
                    "matcher": _matcher(client),
                    "timeoutSec": HOOK_TIMEOUT_S,
                    "bash": f"{run('PreToolUse')} || true",
                }
            ],
            end: [
                {
                    "type": "command",
                    "timeoutSec": HOOK_TIMEOUT_S,
                    "bash": f"{run('SessionEnd')} || true",
                }
            ],
        }

    def hook(event: str) -> dict[str, Any]:
        return {
            "type": "command",
            "name": "loom-code-hook",
            "timeout": HOOK_TIMEOUT_S * 1000,
            "command": run(event),
        }

    return {
        pre: [{"matcher": _matcher(client), "hooks": [hook("PreToolUse")]}],
        end: [{"hooks": [hook("SessionEnd")]}],
    }


def _opencode_plugin(bundle: Path) -> str:
    """OpenCode's plugin entry: it re-exports the bundle's plugin module."""
    return (
        "// Written by `loom install --client opencode`; "
        "`loom install --remove --client opencode` deletes it.\n"
        f"export {{ default }} from {json.dumps((bundle / _OPENCODE_PLUGIN).as_uri())};\n"
    )


def _wrappers(text: str) -> list[Path]:
    """The Cursor capture wrappers `text` names."""
    return sorted({bundles_dir() / m.group(1) / _WRAPPER for m in _CAPTURE.finditer(text)})


def _drop_wrappers(before: str, *, dry_run: bool) -> None:
    """Remove each capture wrapper `before` (hooks.json's text) names: capture is off."""
    for wrapper in _wrappers(before):
        if dry_run:
            print(f"would remove transcript capture {tilde(wrapper)}")
        else:
            wrapper.unlink(missing_ok=True)
            print(f"✓ cursor: removed transcript capture {tilde(wrapper)}")


def _ours(value: object, pattern: re.Pattern[str]) -> bool:
    return pattern.search(json.dumps(value)) is not None


def _without_ours(entries: list[Any], pattern: re.Pattern[str]) -> tuple[list[Any], int | None]:
    """The entries without Loom's (those `pattern` finds), and where the first of Loom's
    stood (None when there was none). In a Gemini CLI matcher group only Loom's hooks go;
    the group goes when that leaves it empty."""
    kept: list[Any] = []
    at: int | None = None
    for entry in entries:
        inner = entry.get("hooks") if isinstance(entry, dict) else None
        if isinstance(inner, list) and any(_ours(h, pattern) for h in inner):
            at = len(kept) if at is None else at
            rest = [h for h in inner if not _ours(h, pattern)]
            if rest:
                kept.append({**entry, "hooks": rest})
        elif _ours(entry, pattern):
            at = len(kept) if at is None else at
        else:
            kept.append(entry)
    return kept, at


def _swap(
    doc: dict[str, Any],
    ours: dict[str, list[dict[str, Any]]],
    path: Path,
    pattern: re.Pattern[str],
) -> bool:
    """Put `ours` in place of Loom's entries (those `pattern` finds) under doc["hooks"]: an
    event's entries go where its first entry of Loom's stood, else last. An event, and
    `hooks` itself, that held only Loom's entries and gets none goes. Whether doc held an
    entry of Loom's."""
    hooks = doc.get("hooks", {})
    if not isinstance(hooks, dict):
        raise HookInstallError(f'{tilde(path)}: "hooks" is not an object; the file was not changed')
    found = False
    for event in [*hooks, *(e for e in ours if e not in hooks)]:
        entries = hooks.get(event, [])
        if not isinstance(entries, list):
            if event in ours:
                raise HookInstallError(
                    f'{tilde(path)}: "hooks.{event}" is not a list; the file was not changed'
                )
            continue
        kept, at = _without_ours(entries, pattern)
        found = found or at is not None
        cut = len(kept) if at is None else at
        merged = kept[:cut] + ours.get(event, []) + kept[cut:]
        if merged:
            hooks[event] = merged
        elif at is not None:
            del hooks[event]
    if hooks:
        doc["hooks"] = hooks
    elif found:
        doc.pop("hooks", None)
    return found


def _read(path: Path) -> str:
    """The text of `path`, its line endings as they are; "" when there is no file."""
    try:
        return path.read_bytes().decode("utf-8")
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeDecodeError) as e:
        raise HookInstallError(f"could not read {tilde(path)} ({e})") from e


def _installed(client: str) -> bool:
    """Whether the client's hook configuration names a bundle: an earlier run installed its
    code hook, or Cursor's transcript capture. A file that cannot be read counts as not."""
    try:
        return _OURS.search(_read(hook_config(client))) is not None
    except HookInstallError:
        return False


def cursor_capture_installed() -> bool:
    """Whether ~/.cursor/hooks.json runs Loom's transcript capture. A file that cannot be
    read counts as not."""
    try:
        return bool(_wrappers(_read(hook_config("cursor"))))
    except HookInstallError:
        return False


def _load(path: Path, text: str, hint: str) -> dict[str, Any]:
    """The JSON object `text`, read from `path`, holds; {} for no file."""
    if not text:
        return {}
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as e:
        if has_json_comments(text):
            raise HookInstallError(
                f"{tilde(path)} holds comments, which `loom install` cannot keep when it "
                f"rewrites the file; the file was not changed. {hint}"
            ) from e
        raise HookInstallError(
            f"{tilde(path)} is not valid JSON ({e}); the file was not changed"
        ) from e
    if not isinstance(doc, dict):
        raise HookInstallError(
            f"{tilde(path)} top level is not a JSON object; the file was not changed"
        )
    return doc


def _dump(doc: dict[str, Any]) -> str:
    return json.dumps(doc, indent=2) + "\n"


def _render(
    client: str,
    path: Path,
    ours: dict[str, list[dict[str, Any]]],
    pattern: re.Pattern[str] = _OURS,
) -> tuple[str, str]:
    """(the hook configuration's text now, its text with `ours` in place of Loom's entries,
    those `pattern` finds: every one, or Cursor's capture alone with `_CAPTURE`); "" for no
    file. Copilot CLI's file is Loom's whole: it holds `ours` or goes. A file that names no
    path `pattern` finds and gets none is not parsed."""
    before = _read(path)
    if client == "copilot":
        return before, _dump({"version": 1, "hooks": ours}) if ours else ""
    if not ours and not pattern.search(before):
        return before, before
    if ours:
        hint = 'Add this under "hooks" yourself:\n' + json.dumps(ours, indent=2)
    else:
        named = (
            f"~/.loom/code-hook/<version>/{_WRAPPER}"
            if pattern is _CAPTURE
            else "~/.loom/code-hook"
        )
        hint = f"Delete the entries that name {named} yourself."
    doc = _load(path, before, hint)
    if not _swap(doc, ours, path, pattern) and not ours:
        return before, before
    if client == "cursor" and ours and "version" not in doc:
        doc = {"version": 1, **doc}
    return before, "" if doc in ({}, {"version": 1}) else _dump(doc)


def _put(path: Path, text: str, *, dry_run: bool) -> None:
    """Write `text` to `path` (owner-only) as it is, or remove `path` when `text` is ""."""
    if dry_run:
        return
    try:
        if text:
            write_private(path, text, newline="")
        else:
            path.unlink(missing_ok=True)
    except OSError as e:
        raise HookInstallError(f"could not write {tilde(path)} ({e})") from e


def _preview(
    client: str,
    path: Path,
    ours: dict[str, list[dict[str, Any]]],
    after: str,
    pattern: re.Pattern[str] = _OURS,
) -> str:
    """What a dry run would do to `path`, whose new text `after` holds `ours` in place of
    the entries `pattern` finds: Loom's own entries only, since the rest of the file can
    hold the token of an earlier install and other servers' credentials."""
    if not after:
        return f"would remove {tilde(path)}"
    if client == "opencode":
        return f"would write the code hook plugin {tilde(path)}"
    if ours:
        return f'would set under "hooks" in {tilde(path)}:\n{json.dumps(ours, indent=2)}'
    whose = "transcript capture's" if pattern is _CAPTURE else "Loom's"
    return f"would remove {whose} entries from {tilde(path)}"


# ---- install -----------------------------------------------------------------------


def checked_clause(client: str) -> str:
    """`experimental, checked with <label> <versions>[; <tools> is/are observed, never
    refused]`, from HOOK_CLIENTS."""
    hook = HOOK_CLIENTS[client]
    clause = f"experimental, checked with {hook.label} {', '.join(hook.checked_versions)}"
    observed = hook.observed_tools
    if observed:
        clause += (
            f"; {listed(observed)} {'is' if len(observed) == 1 else 'are'} observed, never refused"
        )
    return clause


def not_verified_line(client: str) -> str:
    """The line for a client whose allow output no recorded session has confirmed."""
    return f"{client}: {ALLOW_UNVERIFIED}"


def _only_namespace(token: str) -> str:
    """The one namespace the token names, else ""."""
    named = jwt_claims(token).get("namespaces")
    if isinstance(named, list) and len(named) == 1 and isinstance(named[0], str):
        return "" if named[0] in ("", "*") else named[0]
    return ""


class _Install:
    """One `loom install` run's code hooks. Node, the bundle and ~/.loom/config.json are
    settled once, for the first client that needs them; a bundle or config.json that
    failed fails every later client without being tried again, so its line prints once.
    `config` is the result of the run's earlier write of config.json, None when there was
    none."""

    def __init__(
        self,
        server_url: str,
        token: str,
        *,
        dry_run: bool,
        record_sessions: RecordSessions,
        config: bool | None,
    ) -> None:
        self.server_url = server_url
        self.token = token
        self.dry_run = dry_run
        self.record_sessions = record_sessions
        self._node = ""
        self._bundle: tuple[Path, bool] | None = None
        self._bundle_error: HookInstallError | None = None
        self._config = config

    @property
    def bundle_name(self) -> str:
        """The version of the bundle this run installed, else ""."""
        return self._bundle[0].name if self._bundle else ""

    def node(self) -> str:
        if not self._node:
            self._node = resolve_node()[0]
        return self._node

    def bundle(self, *, label: str) -> tuple[Path, bool]:
        """(the installed bundle, whether this run wrote it), with config.json written;
        `label` goes to `config`."""
        if self._bundle_error:
            raise self._bundle_error
        if self._bundle is None:
            try:
                bundle = install_bundle(dry_run=self.dry_run)
                self.config(label=label)
            except HookInstallError as e:
                self._bundle_error = e
                raise
            self._bundle = bundle
        return self._bundle

    def config(self, *, label: str) -> None:
        """~/.loom/config.json at this run's server and token, where the hook reads them.
        The lines it prints name `label`: the client, or Cursor's capture, that first needs
        the file this run."""
        if self._config is None:
            self._config = write_loom_config(
                self.server_url, self.token, label=label, dry_run=self.dry_run
            )
        if not self._config:
            raise HookInstallError("the hook reads its server and token from that file")

    def install(self, client: str) -> None:
        path = hook_config(client)
        ours: dict[str, list[dict[str, Any]]] = {}
        node = ""
        bundle: Path | None = None
        fresh = False
        verified = HOOK_CLIENTS[client].allow_verified
        if verified:
            try:
                node = "" if client == "opencode" else self.node()
                bundle, fresh = self.bundle(label=client)
                if client == "cursor" and not self.dry_run:
                    _cursor_self_test(node, bundle)
            except (HookInstallError, OSError):
                if client == "cursor":
                    self._capture_without_hook(path)
                raise
            ours = {} if client == "opencode" else _entries(client, node, bundle)
        capture = self._cursor_capture(path) if client == "cursor" else None
        if capture:
            ours.setdefault(_EVENTS["cursor"][1], []).append(
                {"command": _sq(str(capture[0])), "timeout": CAPTURE_TIMEOUT_S}
            )
        if client == "opencode":
            before = _read(path)
            after = _opencode_plugin(bundle) if bundle else before
        else:
            before, after = _render(client, path, ours)
        said: list[str] = []
        if capture:
            # The wrapper is written once hooks.json can take its entry, and before it
            # does; the lines print when hooks.json gains the entry or the wrapper changes.
            wrapper, text, lines = capture
            rewrite = _read(wrapper) != text
            if rewrite and not self.dry_run:
                _put(wrapper, text, dry_run=False)
                wrapper.chmod(0o700)
            if rewrite or wrapper not in _wrappers(before):
                said = lines
        self._write(client, path, before, after, ours)
        for line in said:
            print(line)
        if not verified:
            print(not_verified_line(client))
        elif not self.dry_run:
            assert bundle is not None  # every verified client's bundle is installed above
            _report(client, path, node, bundle, before=before, changed=fresh or after != before)

    def _capture_without_hook(self, path: Path) -> None:
        """Cursor's transcript capture when the code hook step failed. Capture installs with
        the hook, so a yes says it was not installed; a no still takes a stored capture out
        as a working hook's run does: its entries in hooks.json's event lists, the file's
        other entries as they are, and its wrapper once the file names it nowhere. A
        hooks.json that cannot be parsed or written is named and left as it is; one that
        cannot be read counts as holding no capture."""
        answer = self.record_sessions.flag
        if answer is None or answer == cursor_capture_installed():
            return
        if answer:
            print("cursor: transcript capture was not installed: it installs with the code hook")
            return
        try:
            before, after = _render("cursor", path, {}, _CAPTURE)
            self._write("cursor", path, before, after, {}, _CAPTURE)
        except HookInstallError as e:
            print(f"cursor: transcript capture was not taken out: {e}", file=sys.stderr)

    def _write(
        self,
        client: str,
        path: Path,
        before: str,
        after: str,
        ours: dict[str, list[dict[str, Any]]],
        pattern: re.Pattern[str] = _OURS,
    ) -> None:
        """Put `after`, rendered from `ours` and `pattern`, in place of `before`, `path`'s
        text, when they differ; a dry run prints what it would do instead. When `after`
        names no capture wrapper, each one `before` names goes: capture is off. A wrapper
        moved to a new bundle version goes with the old version's directory
        (prune_bundles)."""
        if after == before:
            return
        _put(path, after, dry_run=self.dry_run)
        if self.dry_run:
            print(_preview(client, path, ours, after, pattern))
        if not _wrappers(after):
            _drop_wrappers(before, dry_run=self.dry_run)

    def _cursor_capture(self, path: Path) -> tuple[Path, str, list[str]] | None:
        """Cursor's transcript capture when the person keeps it after the record-sessions
        question (a stored entry is kept without asking): its wrapper in the bundle, the
        wrapper's text, and the lines `install` prints when it installs or changes the
        capture; None for no capture. `install` writes the wrapper. It exports the server,
        the token's namespace and the `loom` CLI's directory, then runs the shipped
        capture script. A token that names no single namespace keeps a stored capture as
        it is, its wrapper with the text it has and no lines."""
        stored = _wrappers(_read(path))
        answer = self.record_sessions.answer(
            "cursor", True if stored else None, dry_run=self.dry_run
        )
        if not (stored if answer is None else answer):
            return None
        namespace = _only_namespace(self.token)
        if not namespace and stored:
            # The kept capture reads this run's token from config.json, as a kept hook does.
            self.config(label="cursor capture")
            print(
                "cursor: transcript capture kept as it is: the token does not name exactly "
                "one namespace"
            )
            return stored[-1], _read(stored[-1]), []
        if not namespace:
            print(
                "cursor: transcript capture was not installed: the token does not name exactly "
                "one namespace, so set LOOM_NAMESPACE in the hook yourself "
                "(integrations/cursor/README.md)"
            )
            return None
        bundle, _ = self.bundle(label="cursor capture")
        wrapper = bundle / _WRAPPER
        loom = Path(shutil.which("loom") or Path(sys.executable).with_name("loom")).resolve()
        text = (
            "#!/usr/bin/env bash\n"
            "# Written by `loom install --client cursor`; "
            "`loom install --remove --client cursor` deletes it.\n"
            f"export LOOM_BASE_URL={_sq(self.server_url.rstrip('/'))} "
            f"LOOM_NAMESPACE={_sq(namespace)}\n"
            f'export PATH={_sq(str(loom.parent))}:"$PATH"\n'
            f'exec {_sq(str(bundle / "cursor" / "cursor-session-hook.sh"))} "$@"\n'
        )
        where = f"{tilde(path)} (sessionEnd runs {tilde(wrapper)})"
        if self.dry_run:
            return wrapper, text, [f"would install transcript capture → {where}"]
        return (
            wrapper,
            text,
            [
                f"✓ cursor: transcript capture → {where}",
                f"  turns are stored once namespace {namespace} has Record conversations on "
                "(the dashboard's Conversations page, or conversation.set_logging)",
            ],
        )


def _cursor_self_test(node: str, bundle: Path) -> None:
    """Run the installed hook on a call it lets run, as Cursor would, and refuse unless it
    exits 0 printing exactly the bundle's Cursor allow output: Cursor blocks a call whose
    hook output does not match its schema."""
    with tempfile.TemporaryDirectory() as cwd:
        payload = {
            **_CURSOR_SELFTEST_PAYLOAD,
            "workspace_roots": [cwd],
            "tool_input": {**_CURSOR_SELFTEST_PAYLOAD["tool_input"], "cwd": cwd},
        }
        allow = (bundle / "lib" / "allow-output.mjs").as_uri()
        try:
            expected = subprocess.run(
                [node, "--input-type=module", "-e", _READ_CURSOR_ALLOW, allow],
                capture_output=True,
                text=True,
                timeout=NODE_TIMEOUT_S,
                check=True,
            ).stdout
            hook = subprocess.run(
                [node, str(bundle / _SHUNT), "PreToolUse", "cursor"],
                input=json.dumps(payload),
                capture_output=True,
                text=True,
                timeout=NODE_TIMEOUT_S,
                cwd=cwd,
                check=False,
            )
            ok = hook.returncode == 0 and hook.stdout.removesuffix("\n") == expected
        except (OSError, subprocess.SubprocessError):
            ok = False
    if not ok:
        raise HookInstallError(
            "the code hook did not print Cursor's allow output, so it was not installed"
        )


def _report(
    client: str, path: Path, node: str, bundle: Path, *, before: str, changed: bool
) -> None:
    version = bundle.name
    if not changed:
        print(f"✓ {client}: code hook unchanged → {tilde(path)} ({version})")
        return
    older = sorted(set(_OURS.findall(before)) - {version})
    hook = HOOK_CLIENTS[client]
    if older:
        print(f"✓ {client}: code hook updated {older[-1]} → {version} → {tilde(path)}")
    else:
        pre, end = _EVENTS[client]
        tools = ", ".join((*hook.judged_tools, *hook.observed_tools))
        print(f"✓ {client}: code hook → {tilde(path)} ({pre}: {tools}{f'; {end}' if end else ''})")
    runs = (
        f"in {hook.label}'s process: {tilde(bundle / _OPENCODE_PLUGIN)}"
        if client == "opencode"
        else f"{node} {tilde(bundle / _SHUNT)}"
    )
    for line in (
        f"runs {runs}",
        checked_clause(client),
        "Code lookups and the paths and line ranges of local reads and searches the hook "
        "checks are recorded per session; the repository's maintainers can see them.",
        "Hook off for one repository: git config loom.codeShunt off    "
        "Hook off everywhere: LOOM_CODE_SHUNT=off (reads are still recorded)",
        f"Stop recording: LOOM_SHUNT_REPORT=off (in the environment {hook.label} starts in)",
        "Check: loom doctor --client",
        f"Remove: loom install --remove --client {client}",
    ):
        print(f"  {line}")


def chosen_clients(
    clients: Sequence[str], *, named: bool, hook: bool | None, dry_run: bool
) -> list[str]:
    """The clients whose code hook this run installs. A client named with --client gets it
    unless --no-hook. Auto-detect writes MCP entries only: `--hook` installs every detected
    client's hook without asking; otherwise, for each detected client whose configuration
    names no code hook (`hook_state`; Cursor's capture wrapper is not one), it asks on a
    terminal and else prints the command that adds it. On Windows, none: the entries are
    shell command lines."""
    if sys.platform == "win32":
        if hook is not False:
            for client in clients:
                if client in HOOK_INSTALL_CLIENTS:
                    print(
                        f"{client}: {HOOK_PLATFORM_NOTE}"
                        if HOOK_CLIENTS[client].allow_verified
                        else not_verified_line(client)
                    )
        return []
    if named:
        if hook:
            for client in clients:
                if client in PLUGIN_HOOK_CLIENTS:
                    print(
                        f"{HOOK_CLIENTS[client].label}: the code hook ships with the plugin; "
                        "--hook has no effect"
                    )
        return [] if hook is False else [c for c in clients if c in HOOK_INSTALL_CLIENTS]
    detected = [c for c in clients if c in HOOK_INSTALL_CLIENTS]
    offered = [c for c in detected if HOOK_CLIENTS[c].allow_verified]
    if hook is False or not detected:
        return []
    if hook:
        for client in detected:
            if client not in offered:
                print(not_verified_line(client))
        return offered
    new = [c for c in offered if hook_state(c).bundle is None]
    if dry_run or not sys.stdin.isatty():
        for client in new:
            print(f"To add the code hook: loom install --client {client}")
        return []
    return [c for c in new if _ask(c)]


def _ask(client: str) -> bool:
    label = HOOK_CLIENTS[client].label
    clause = checked_clause(client)
    try:
        reply = input(
            f"Add the Loom code hook for {label}? It answers whole-file reads and one-file "
            "symbol searches from the code index, and records the paths of the reads and "
            "searches it checks; the repository's maintainers can see them. "
            f"{clause[0].upper()}{clause[1:]}. [y/N] "
        )
    except EOFError:
        return False
    return reply.strip().lower() in {"y", "yes"}


def install_hooks(
    clients: Sequence[str],
    chosen: Sequence[str],
    *,
    server_url: str,
    token: str,
    dry_run: bool,
    record_sessions: RecordSessions,
    config: bool | None = None,
) -> list[str]:
    """Install the code hook of each `chosen` client, printing what each got; the clients
    that failed. One failing client does not stop the others. Another of `clients` whose
    hook an earlier run installed reads this run's server and token from ~/.loom/config.json
    too, so the file is written for it as well. `config` is the result of this run's
    earlier write of that file (Codex's capture), which is then neither written nor
    reported again; None when there was none."""
    run = _Install(
        server_url, token, dry_run=dry_run, record_sessions=record_sessions, config=config
    )
    failed = []
    kept = [c for c in clients if c in HOOK_INSTALL_CLIENTS and c not in chosen and _installed(c)]
    for client in [*chosen, *kept]:
        try:
            if client in chosen:
                run.install(client)
            else:
                run.config(label=client)
        except (HookInstallError, OSError) as e:
            print(f"ERROR ({client}): {e}", file=sys.stderr)
            failed.append(client)
    if chosen and not dry_run:
        prune_bundles(keep=run.bundle_name)
    return failed


# ---- remove ------------------------------------------------------------------------


def remove_hooks(clients: Sequence[str], *, name: str, dry_run: bool) -> int:
    """`loom install --remove`: per client, Loom's hook entries, the MCP entry named `name`
    when it carries the `X-Loom-Client` header install writes, and Cursor's capture
    wrapper; then the bundle versions no client names. Exit 1 when a client failed."""
    failed = False
    for client in clients:
        try:
            done, left = _remove(client, name=name, dry_run=dry_run)
        except (HookInstallError, OSError) as e:
            print(f"ERROR ({client}): {e}", file=sys.stderr)
            failed = True
            continue
        for line in done or [f"{client}: nothing to remove"]:
            print(line)
        if left:
            print(left)
    if not dry_run:
        prune_bundles()
    return 1 if failed else 0


def _remove(client: str, *, name: str, dry_run: bool) -> tuple[list[str], str]:
    """(a line for each thing removed for `client`, the line for an MCP entry left). Every
    file is read and parsed before one is changed, so a file that cannot be read leaves
    them all as they were."""
    verb = "would remove" if dry_run else "removed"
    path = hook_config(client)
    if client == "opencode":
        # The plugin directory is Loom's whole: it goes when its entry names a bundle.
        before = _read(path)
        after = "" if _OURS.search(before) else before
    else:
        before, after = _render(client, path, {})
    mcp = resolve_install_path(client)
    # Gemini CLI's MCP entry is in the file that holds its hook entries.
    text = after if mcp == path else _read(mcp)
    mcp_after, entry = text, None
    if text:
        try:
            mcp_after, entry = remove_nested_key(text, config_path_keys(client), name)
        except JsoncEditError as e:
            raise HookInstallError(
                f"{tilde(mcp)} could not be read ({e.reason}); it was not changed"
            ) from e
    ours = _written_by_install(entry, client)
    done: list[str] = []
    if after != before:
        if client == "opencode":
            if not dry_run:
                shutil.rmtree(path.parent)
            done.append(f"✓ {client}: {verb} the code hook plugin {tilde(path.parent)}")
        else:
            if not (ours and mcp == path):  # else the MCP write below carries `after`
                _put(path, after, dry_run=dry_run)
            done.append(f"✓ {client}: {verb} the code hook entries from {tilde(path)}")
    left = ""
    if ours:
        empty = re.fullmatch(r"\s*\{\s*\}\s*", mcp_after)
        _put(mcp, "" if empty else mcp_after, dry_run=dry_run)
        done.append(f"✓ {client}: {verb} MCP entry '{name}' from {tilde(mcp)}")
    elif entry is not None:
        left = (
            f"left '{name}' in {tilde(mcp)}: it has no X-Loom-Client: {client} header, "
            "which `loom install` writes; delete it by hand"
        )
    for wrapper in _wrappers(before):
        if not dry_run:
            wrapper.unlink(missing_ok=True)
        done.append(f"✓ {client}: {verb} the capture wrapper {tilde(wrapper)}")
    return done, left


# ---- what is installed, for `loom doctor --client` -------------------------------------


@dataclass(frozen=True)
class HookState:
    """One client's code hook as its configuration names it."""

    client: str
    config: Path
    # The bundle the hook runs and its version, and the Node that runs it ("" under
    # OpenCode, which loads the bundle in its own process). No bundle: the configuration
    # names no Loom hook (an entry, or OpenCode's plugin file).
    bundle: Path | None = None
    version: str = ""
    node: str = ""
    # What keeps the hook from running: its Node or its bundle is gone.
    problems: tuple[str, ...] = ()


def _texts(value: object) -> Iterator[str]:
    """Every string in a JSON value."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _texts(item)
    elif isinstance(value, list):
        for item in value:
            yield from _texts(item)


def _hook_command(client: str, text: str) -> tuple[str, Path] | None:
    """(the Node, the hook script) of the first entry of Loom's hook in the configuration
    `text`; for OpenCode ("", the bundle's plugin module its plugin file loads)."""
    if client == "opencode":
        found = re.search(r'from ("[^"\n]*")', text)
        try:
            url = urlsplit(json.loads(found.group(1))) if found else None
        except ValueError:
            return None
        return ("", Path(unquote(url.path))) if url and url.scheme == "file" else None
    try:
        doc = load_object(text)
    except JsoncEditError:
        return None
    for command in _texts(doc):
        try:
            words = shlex.split(command)
        except ValueError:
            continue
        if len(words) > 1 and words[1].endswith(f"/{_SHUNT}") and _OURS.search(words[1]):
            return words[0], Path(words[1])
    return None


def hook_state(client: str) -> HookState:
    """The code hook `loom install` left in `client`'s configuration, read without running
    it: the bundle and the Node it runs, and which of them is gone."""
    config = hook_config(client)
    try:
        found = _hook_command(client, config.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        found = None
    version = _OURS.search(str(found[1])) if found else None
    if not found or not version:
        return HookState(client, config)
    node, script = found
    problems = []
    if node and not (os.path.isfile(node) and os.access(node, os.X_OK)):
        problems.append(f"the Node it runs, {node}, is gone")
    if not script.is_file():
        problems.append(f"its bundle file {tilde(script)} is gone")
    return HookState(
        client,
        config,
        bundle=script.parents[1],
        version=version.group(1),
        node=node,
        problems=tuple(problems),
    )


def _written_by_install(entry: object, client: str) -> bool:
    """Whether an MCP entry carries the `X-Loom-Client: <client>` header that only
    `loom install` writes."""
    headers = entry.get("headers") if isinstance(entry, dict) else None
    return isinstance(headers, dict) and headers.get("X-Loom-Client") == client


def wrote_mcp_entry(client: str) -> bool:
    """Whether `client`'s MCP configuration holds an entry `loom install` wrote."""
    try:
        servers: object = load_object(resolve_install_path(client).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, JsoncEditError):
        return False
    for key in config_path_keys(client):
        servers = servers.get(key) if isinstance(servers, dict) else None
    return isinstance(servers, dict) and any(
        _written_by_install(entry, client) for entry in servers.values()
    )
