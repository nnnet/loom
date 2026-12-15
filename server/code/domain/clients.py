"""The coding-agent clients Loom attributes code calls to, and the six that run a code
hook. Pure."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

# The declared-id rule (server/observability/invocation.py `_ID`); a test holds them equal.
ID_RE = r"^[a-zA-Z0-9_.:-]{1,128}$"

# The Claude Code and Codex code hooks ship with the Loom plugin; the others are installed
# by `loom install --client <id>`.
PLUGIN_HOOK_CLIENTS: frozenset[str] = frozenset({"claude-code", "codex"})
# Why `loom install` writes no code hook for a client with `allow_verified` False.
ALLOW_UNVERIFIED = (
    "the code hook is not installed until a recorded session confirms the output the hook "
    "prints for a call it lets run"
)


@dataclass(frozen=True)
class HookClient:
    id: str
    label: str
    experimental: bool
    checked_versions: tuple[str, ...]
    # tool names (TOOL grammar) the hook may refuse
    judged_tools: tuple[str, ...]
    # tool names recorded as decision='observed', never refused
    observed_tools: tuple[str, ...]
    # what the server learns of the client's MCP code calls: with "header" the client only
    # when its MCP entry sends `X-Loom-Client`, without which the calls count as `mcp`
    mcp_attributed: Literal["session", "client", "header", "none"]
    # a fixture proved the refusal text reaches the model
    refusal_verified: bool
    # calls of the tool an answer named are measured: by the server (MCP calls carry the
    # session) or by the hook's follow-up row with a fixture
    tool_follow_verified: bool
    # a recorded session showed that the allow output lib/allow-output.mjs holds for the
    # client lets a call run; until then `loom install` writes no code hook entry for it
    allow_verified: bool

    @property
    def install_hint(self) -> str:
        """How this client gets its code hook: the Claude Code and Codex hooks ship with the
        plugin, so `loom install` (MCP only for them) is the wrong advice, and `loom install`
        writes none for a client whose allow output is not verified."""
        if self.id in PLUGIN_HOOK_CLIENTS:
            return "install or enable the Loom plugin; LOOM_SHUNT_REPORT=off also stops hook events"
        if not self.allow_verified:
            return ALLOW_UNVERIFIED
        return f"loom install --client {self.id}"


CLIENT_IDS: tuple[str, ...] = (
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
CLIENT_LABELS: Mapping[str, str] = MappingProxyType(
    {
        "claude-code": "Claude Code",
        "codex": "Codex",
        "cursor": "Cursor (Grok Build)",
        "copilot": "GitHub Copilot CLI",
        "gemini": "Gemini CLI",
        "opencode": "OpenCode",
        "mcp": "Other MCP client",
        "sdk": "SDK or HTTP",
        "dashboard": "Dashboard",
        "unknown": "Older plugin (client unknown)",
    }
)
HOOK_CLIENTS: Mapping[str, HookClient] = MappingProxyType(
    {
        c.id: c
        for c in (
            HookClient(
                id="claude-code",
                label=CLIENT_LABELS["claude-code"],
                experimental=False,
                checked_versions=(),
                judged_tools=("Read", "Grep", "Bash"),
                observed_tools=(),
                mcp_attributed="session",
                refusal_verified=True,
                tool_follow_verified=True,
                allow_verified=True,
            ),
            HookClient(
                id="codex",
                label=CLIENT_LABELS["codex"],
                experimental=False,
                checked_versions=("0.177.3",),
                judged_tools=("Bash",),
                observed_tools=(),
                mcp_attributed="client",
                refusal_verified=True,
                tool_follow_verified=True,
                allow_verified=True,
            ),
            HookClient(
                id="cursor",
                label=CLIENT_LABELS["cursor"],
                experimental=True,
                checked_versions=("3.34.14", "3.34.23"),
                judged_tools=("Shell", "Grep"),
                observed_tools=("Read",),
                mcp_attributed="header",
                refusal_verified=False,
                tool_follow_verified=False,
                allow_verified=True,
            ),
            HookClient(
                id="copilot",
                label=CLIENT_LABELS["copilot"],
                experimental=True,
                checked_versions=("1.0.125",),
                judged_tools=("bash",),
                observed_tools=("view", "grep", "rg"),
                mcp_attributed="header",
                refusal_verified=False,
                tool_follow_verified=False,
                allow_verified=True,
            ),
            HookClient(
                id="gemini",
                label=CLIENT_LABELS["gemini"],
                experimental=True,
                checked_versions=("0.73.0",),
                judged_tools=(
                    "read_file",
                    "grep_search",
                    "search_file_content",
                    "run_shell_command",
                ),
                observed_tools=(),
                mcp_attributed="header",
                refusal_verified=True,
                tool_follow_verified=True,
                allow_verified=True,
            ),
            HookClient(
                id="opencode",
                label=CLIENT_LABELS["opencode"],
                experimental=True,
                checked_versions=("2.5.1",),
                judged_tools=("read", "grep", "shell"),
                observed_tools=(),
                mcp_attributed="header",
                refusal_verified=True,
                tool_follow_verified=True,
                allow_verified=True,
            ),
        )
    }
)
# The clients whose code hook `loom install --client <id>` installs.
HOOK_INSTALL_CLIENTS: tuple[str, ...] = tuple(
    c for c in HOOK_CLIENTS if c not in PLUGIN_HOOK_CLIENTS
)
# Clients whose calls the adoption report counts: every agent client; people's dashboard
# calls are not.
REPORT_CLIENTS: tuple[str, ...] = tuple(c for c in CLIENT_IDS if c != "dashboard")

_MCP_WORDS = {
    "session": "client and session",
    "client": "client; session not attributed",
    "header": "client if the MCP entry sends `X-Loom-Client`; session not attributed",
    "none": "neither",
}
_TABLE_HEAD = (
    "Client",
    "Code hook",
    "Calls refused",
    "Calls observed only",
    "MCP calls attributed",
    "Versions checked",
)


def listed(words: Sequence[str]) -> str:
    """`words` joined as prose: "A", "A and B", "A, B and C"."""
    return words[0] if len(words) == 1 else f"{', '.join(words[:-1])} and {words[-1]}"


def _cell(values: tuple[str, ...], *, code: bool) -> str:
    return ", ".join(f"`{v}`" if code else v for v in values) or "—"


def render_client_table(shipped: Collection[str]) -> str:
    """The docs table of the hook clients in `shipped`, in `HOOK_CLIENTS` order: client,
    code hook, calls refused, calls observed only, MCP calls attributed, versions checked.
    The page lists only the clients whose hook ships. Columns are padded as the docs
    formatter pads them, so the page holds this text unchanged."""
    rows = [_TABLE_HEAD] + [
        (
            c.label,
            "experimental" if c.experimental else "yes",
            _cell(c.judged_tools, code=True),
            _cell(c.observed_tools, code=True),
            _MCP_WORDS[c.mcp_attributed],
            _cell(c.checked_versions, code=False),
        )
        for c in HOOK_CLIENTS.values()
        if c.id in shipped
    ]
    widths = [max(3, *(len(row[i]) for row in rows)) for i in range(len(_TABLE_HEAD))]

    def line(cells: tuple[str, ...]) -> str:
        return "| " + " | ".join(c.ljust(w) for c, w in zip(cells, widths, strict=True)) + " |"

    return "\n".join([line(rows[0]), line(tuple("-" * w for w in widths)), *map(line, rows[1:])])
